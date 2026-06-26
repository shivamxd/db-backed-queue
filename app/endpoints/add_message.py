from fastapi import APIRouter, HTTPException
from app.queue.queue_client import QueueClient
from app.models.endpoint_models import EnqueueRequest, EnqueueResponse, BatchEnqueueRequest, BatchEnqueueResponse

router = APIRouter(prefix="/queue", tags=["Queue"])

queue_client = QueueClient()


@router.post(
    "/enqueue",
    response_model=EnqueueResponse,
    status_code=201,
)
async def enqueue_message(request: EnqueueRequest):
    try:
        message_uuid = await queue_client.enqueue(
            message_payload=request.message_payload,
            topic=request.topic,
            priority=request.priority,
        )

        return EnqueueResponse(
            message_uuid=str(message_uuid)
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )

@router.post(
    "/enqueue-batch",
    response_model=BatchEnqueueResponse,
    status_code=201,
)
async def enqueue_batch(
    request: BatchEnqueueRequest,
):
    message_uuids = await queue_client.enqueue_batch(
        request.messages
    )

    return BatchEnqueueResponse(
        message_uuids=message_uuids,
        message_count=len(message_uuids),
    )