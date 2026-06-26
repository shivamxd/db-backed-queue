import asyncio
import uuid

from app.queue.queue_client import QueueClient
from app.queue.queue_models import PriorityType

DATABASE_URL = "postgresql://postgres:admin@localhost:5432/mydb"

NUM_WORKERS = 100


async def worker(worker_number: int, queue: QueueClient):
    worker_id = f"worker-{worker_number}-{uuid.uuid4()}"

    message = await queue.dequeue(
        topic="invoice",
        priority_type=PriorityType.PRIORITY,
        worker_id=worker_id,
    )

    if message is None:
        print(f"{worker_id}: No message found")
        return None

    print(
        f"{worker_id}: Picked "
        f"id={message.id}, "
        f"uuid={message.message_uuid}, "
        f"priority={message.priority}"
    )

    return message.id


async def main():
    queue = QueueClient()

    await queue.connect()

    tasks = [
        worker(i, queue)
        for i in range(NUM_WORKERS)
    ]

    results = await asyncio.gather(*tasks)

    await queue.close()

    picked_messages = [r for r in results if r is not None]

    print()
    print(f"Workers           : {NUM_WORKERS}")
    print(f"Messages picked   : {len(picked_messages)}")
    print(f"Unique messages   : {len(set(picked_messages))}")

    if len(picked_messages) == len(set(picked_messages)):
        print("✅ No duplicate messages were dequeued.")
    else:
        print("❌ Duplicate dequeue detected!")

async def ackk():
    queue = QueueClient()

    await queue.connect()

    print(await queue.find_stuck_messages(2))

    await queue.close()



if __name__ == "__main__":
    # asyncio.run(main())
    asyncio.run(ackk())