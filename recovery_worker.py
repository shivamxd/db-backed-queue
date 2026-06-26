import asyncio
import logging
import os

from app.queue.queue_client import QueueClient


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def recovery_loop():
    queue = QueueClient()

    await queue.connect()

    try:
        while True:
            stuck_messages = await queue.find_stuck_messages(
                timeout_seconds=int(os.getenv("RECOVERY_WORKER_TIMEOUT", 360))
            )

            if stuck_messages:
                logger.info(
                    "Found %d stuck messages",
                    len(stuck_messages),
                )

            for message in stuck_messages:
                await queue.fail(message.message_uuid)

            await asyncio.sleep(60)

    finally:
        await queue.close()


if __name__ == "__main__":
    asyncio.run(recovery_loop())