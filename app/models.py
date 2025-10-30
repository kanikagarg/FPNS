from datetime import datetime
from typing import Optional, Dict, Any
from sqlmodel import SQLModel, Field, Column, JSON, UniqueConstraint
from pydantic import BaseModel
from enums import JobStatus
import uuid

class File(SQLModel, table=True):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex, primary_key=True, index=True)
    original_name: str
    stored_path: str
    size_bytes: int
    content_type: str
    sha256: Optional[str] = None
    created_at: datetime = Field(default_factory=datetime.utcnow, index=True)
    # optional: arbitrary metadata like uploader id, tags, etc.
    meta: Optional[Dict[str, Any]] = Field(default=None, sa_column=Column(JSON))
    table_name: Optional[str]=None

class Job(SQLModel, table=True):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex, primary_key=True, index=True)
    file_id: str = Field(index=True, foreign_key="file.id")
    status: JobStatus = Field(default=JobStatus.PENDING)
    attempts: int = 0
    error_message: Optional[str] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    created_at: datetime = Field(default_factory=datetime.utcnow, index=True)
    # for traceability / extensibility
    notify_email: Optional[str] = None
    notify_webhook: Optional[str] = None


class StudentsRecord(SQLModel, table=True):
    __tablename__ = "student_record"
    __table_args__ = (UniqueConstraint("enrollment_id"),)
    id: Optional[int] = Field(default=None, primary_key=True)
    enrollment_id: str = Field(index=True)
    source_file_id: str = Field(index=True, foreign_key="file.id")
    firstname: str = Field(index=True)
    lastname:str = Field()
    final_percentage: int=Field()
    passing_year: float=Field()
    created_at: datetime = Field(default_factory=datetime.utcnow, index=True)

