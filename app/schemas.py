from pydantic import BaseModel, Field, HttpUrl, EmailStr
from typing import Optional
from enums import JobStatus

class UploadResponse(BaseModel):
    jobId: str = Field(..., alias="jobId")
    fileId: str
    filename: str
    content_type: str
    size_bytes: int
    status: JobStatus

class StatusResponse(BaseModel):
    jobId: str
    status: JobStatus
    attempts: int
    error_message: Optional[str] = None
