from sqlalchemy import Column, Integer, String, JSON, DateTime, func, Enum, Boolean
from core.database import Base
import enum


class PriorityEnum(str, enum.Enum):
    high = "high"
    medium = "medium"
    low = "low"


class JobStatus(str, enum.Enum):
    pending = "pending"
    running = "running"
    completed = "completed"
    failed = "failed"
    cancelled = "cancelled"


class Job(Base):
    __tablename__ = "jobs"
    id = Column(Integer, primary_key=True, nullable=False, index=True)
    command = Column(String, nullable=False)
    max_retries = Column(Integer, nullable=True, default=3)
    retry_count = Column(Integer, nullable=True, default=0)
    result = Column(JSON, nullable=True)
    priority = Column(Enum(PriorityEnum), index=True, default=PriorityEnum.medium)
    status = Column(Enum(JobStatus), index=True, default=JobStatus.pending)
    logs = Column(JSON, nullable=True)
    cancellable = Column(Boolean, default=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)
