from pydantic import BaseModel
from typing import Any
from types.type import PriorityEnum
import enum

class JobCreate(BaseModel):
    command: str
    max_retries: int = 3
    cancellable: bool = False
    priority: PriorityEnum = PriorityEnum.medium 



class JobResponse(BaseModel):
    id: int
    command: str
    priority: PriorityEnum
    result: Any | None
    logs: str | None
    
    class Config:
        orm_mode=True
