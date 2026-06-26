from typing import Any
from uuid import UUID
from pydantic import BaseModel, Field
from app.queue.queue_models import Priority
from datetime import datetime



class EnqueueRequest(BaseModel):
    message_payload: dict[str, Any]
    topic: str = Field(..., min_length=1)
    priority: Priority = Priority.MEDIUM


class EnqueueResponse(BaseModel):
    message_uuid: str

class BatchEnqueueRequest(BaseModel):
    messages: list[EnqueueRequest]


class BatchEnqueueResponse(BaseModel):
    message_uuids: list[UUID]
    message_count: int



class QueueMessage(BaseModel):
    id: int
    message_uuid: UUID
    message_payload: dict[str, Any]
    status: str
    topic: str
    priority: int
    retry_count: int
    worker_id: str | None
    created_at: datetime
    updated_at: datetime