from datetime import datetime
from enum import IntEnum, Enum
from typing import Any
from uuid import UUID

from pydantic import BaseModel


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

class Priority(IntEnum):
    LOW = 1
    MEDIUM = 2
    HIGH = 3


class PriorityType(str, Enum):
    FIFO = "fifo"
    PRIORITY = "priority"