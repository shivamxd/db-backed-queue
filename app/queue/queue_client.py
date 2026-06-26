import json
from typing import Any
from uuid import UUID, uuid7
from asyncpg import Record
from dotenv import load_dotenv
import os
import asyncpg
from app.queue.queue_models import Priority, PriorityType, QueueMessage

load_dotenv()



async def init_connection(conn: asyncpg.Connection):
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


FIFO_DEQUEUE_QUERY = """
WITH next_message AS (
    SELECT id
    FROM queue
    WHERE
        topic = $1
        AND status IN ('new')
    ORDER BY
        created_at ASC,
        priority DESC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE queue q
SET
    status = 'processing',
    worker_id = $2
FROM next_message
WHERE q.id = next_message.id
RETURNING
    q.*;
"""

PRIORITY_DEQUEUE_QUERY = """
WITH next_message AS (
    SELECT id
    FROM queue
    WHERE
        topic = $1
        AND status IN ('new')
    ORDER BY
        priority DESC,
        created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE queue q
SET
    status = 'processing',
    worker_id = $2
FROM next_message
WHERE q.id = next_message.id
RETURNING
    q.*;
"""


class QueueClient:
    def __init__(
        self,
        *,
        min_pool_size: int = 10,
        max_pool_size: int = 20,
    ):
        self._min_pool_size = min_pool_size
        self._max_pool_size = max_pool_size
        self._pool: asyncpg.Pool | None = None
        self._max_retries = int(os.getenv("MAX_RETRIES", 5))

    async def connect(self) -> None:
        """Create the PostgreSQL connection pool."""

        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                user=os.getenv("DB_USERNAME"),
                password=os.getenv("DB_PASSWORD"),
                database=os.getenv("DB_NAME"),
                host=os.getenv("DB_HOST"),
                port=os.getenv("DB_PORT"),
                min_size=self._min_pool_size,
                max_size=self._max_pool_size,
                init=init_connection,
            )

    async def close(self) -> None:
        """Close the PostgreSQL connection pool."""

        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def enqueue(
            self,
            message_payload: dict[str, Any],
            topic: str,
            priority: Priority = Priority.MEDIUM,
    ) -> UUID:
        """
        Add a message to the queue.

        Returns:
            UUID of the inserted message.
        """

        if self._pool is None:
            raise RuntimeError(
                "QueueClient.connect() must be called before using the client."
            )

        if priority not in (1, 2, 3):
            raise ValueError("Priority must be 1 (Low), 2 (Medium) or 3 (High).")

        message_uuid = uuid7()

        query = """
            INSERT INTO queue (
                message_uuid,
                message_payload,
                topic,
                priority
            )
            VALUES (
                $1,
                $2::jsonb,
                $3,
                $4
            );
        """

        async with self._pool.acquire() as conn:
            await conn.execute(
                query,
                message_uuid,
                message_payload,
                topic,
                priority,
            )

        return message_uuid

    async def enqueue_batch(
            self,
            messages: list,
    ) -> list[UUID]:
        if self._pool is None:
            raise RuntimeError(
                "QueueClient.connect() must be called first."
            )

        uuids = [uuid7() for _ in messages]

        query = """
        INSERT INTO queue (
            message_uuid,
            message_payload,
            topic,
            priority
        )
        SELECT *
        FROM UNNEST(
            $1::uuid[],
            $2::jsonb[],
            $3::text[],
            $4::smallint[]
        );
        """

        async with self._pool.acquire() as conn:
            await conn.execute(
                query,
                uuids,
                [m.message_payload for m in messages],
                [m.topic for m in messages],
                [int(m.priority) for m in messages],
            )

        return uuids

    async def dequeue(
            self,
            topic: str,
            priority_type: PriorityType,
            worker_id: str | None = None,
    ) -> QueueMessage | None:
        """
        Atomically dequeues a single message and marks it as processing.
        """

        if self._pool is None:
            raise RuntimeError(
                "QueueClient.connect() must be called before using the client."
            )

        query = (
            FIFO_DEQUEUE_QUERY
            if priority_type == PriorityType.FIFO
            else PRIORITY_DEQUEUE_QUERY
        )

        async with self._pool.acquire() as conn:
            row: Record | None = await conn.fetchrow(
                query,
                topic,
                worker_id,
            )

        if row is None:
            return None

        return QueueMessage.model_validate(dict(row))

    async def ack(self, message_uuid: UUID) -> bool:
        query = """
        WITH moved AS (
        DELETE FROM queue
        WHERE
        message_uuid = $1
        AND status = 'processing'
            RETURNING *
        )
        INSERT INTO processed_queue (
            id,
            message_uuid,
            message_payload,
            status,
            topic,
            priority,
            retry_count,
            worker_id,
            created_at,
            updated_at
        )
        SELECT
            id,
            message_uuid,
            message_payload,
            'processed'::queue_status,
            topic,
            priority,
            retry_count,
            NULL,
            created_at,
            NOW()
        FROM moved;
        """

        async with self._pool.acquire() as conn:
            result = await conn.execute(query, message_uuid)

        return result == "INSERT 0 1"

    async def fail(
            self,
            message_uuid: UUID,
    ) -> bool:
        """
        Marks a message as failed.

        If retry_count reaches max_retries, the message is moved to failed_queue.
        Otherwise it is returned to the queue with status='new'.
        """

        if self._pool is None:
            raise RuntimeError(
                "QueueClient.connect() must be called before using the client."
            )

        update_query = """
        UPDATE queue
        SET
            retry_count = retry_count + 1,
            status = CASE
                WHEN retry_count + 1 >= $2
                    THEN 'failed'::queue_status
                ELSE 'new'::queue_status
            END,
            worker_id = NULL,
            updated_at = NOW()
        WHERE
            message_uuid = $1
            AND status = 'processing'
        RETURNING *;
        """

        move_query = """
        WITH moved AS (
            DELETE FROM queue
            WHERE
                message_uuid = $1
                AND status = 'failed'
            RETURNING *
        )
        INSERT INTO failed_queue (
            id,
            message_uuid,
            message_payload,
            status,
            topic,
            priority,
            retry_count,
            worker_id,
            created_at,
            updated_at
        )
        SELECT
            id,
            message_uuid,
            message_payload,
            status,
            topic,
            priority,
            retry_count,
            worker_id,
            created_at,
            updated_at
        FROM moved;
        """

        async with self._pool.acquire() as conn:
            async with conn.transaction():

                row = await conn.fetchrow(
                    update_query,
                    message_uuid,
                    self._max_retries,
                )

                if row is None:
                    return False

                if row["status"] == "failed":
                    await conn.execute(
                        move_query,
                        message_uuid,
                    )

        return True

    async def find_stuck_messages(
            self,
            timeout_seconds: int = 300,
    ) -> list[QueueMessage]:
        """
        Returns all messages that have been in the 'processing'
        state longer than timeout_seconds.

        These messages can then be passed to fail().
        """

        if self._pool is None:
            raise RuntimeError(
                "QueueClient.connect() must be called before using the client."
            )

        query = """
        SELECT
            *
        FROM
            queue
        WHERE
            status = 'processing'
            AND updated_at <= NOW() - ($1 * INTERVAL '1 second')
        ORDER BY
            updated_at ASC;
        """

        async with self._pool.acquire() as conn:
            rows: list[Record] = await conn.fetch(
                query,
                timeout_seconds,
            )

        messages: list[QueueMessage] = []

        for row in rows:
            data = dict(row)
            messages.append(
                QueueMessage.model_validate(data)
            )

        return messages