"""Application entry point for FPNS API Server."""

import os
import pathlib, shutil, uuid, hashlib
from typing import Optional

from fastapi import FastAPI, File, UploadFile, Form, Depends
from fastapi import HTTPException
from fastapi.middleware.cors import CORSMiddleware

from sqlmodel import Session
from db import init_db, get_session
from models import File as FileModel, Job as JobModel
from schemas import UploadResponse, StatusResponse
from enums import JobStatus
from publisher import JobPublisher

app = FastAPI(title="FPNS API", version="1.0.0")

app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)


from dotenv import load_dotenv
load_dotenv()
import os
RABBIT_URL = os.getenv("RABBIT_URL")
# print("RABBIT URL (worker):", RABBIT_URL)


@app.on_event("startup")
async def _startup():
    init_db()
    app.state.publisher = JobPublisher(RABBIT_URL)
    await app.state.publisher.connect()

@app.on_event("shutdown")
async def shutdown():
    pub = getattr(app.state, "publisher", None)
    if pub:
        await pub.close()

UPLOAD_DIR = pathlib.Path("uploads")
UPLOAD_DIR.mkdir(exist_ok=True)

def _stream_save_and_hash(src_file, dest_path: pathlib.Path) -> int:
    """Stream file to disk, compute sha256, return size."""
    hasher = hashlib.sha256()
    total = 0
    with dest_path.open("wb") as out:
        while True:
            chunk = src_file.read(1024 * 1024)  # 1MB chunks
            if not chunk:
                break
            out.write(chunk)
            hasher.update(chunk)
            total += len(chunk)
    return total, hasher.hexdigest()

@app.post("/upload", response_model=UploadResponse)
async def upload(files: UploadFile = File(),
    metadata: Optional[str] = Form(None ),  # optional metadata
    notify_email: Optional[str] = Form(None),      # optional metadata
    notify_webhook: Optional[str] = Form(None),    # optional metadata
    session: Session = Depends(get_session),
):
    if files.content_type not in {"text/csv", "application/octet-stream"}:
        raise HTTPException(400, f"Unsupported file type: {files.content_type}")
    try:
        path_to_store = UPLOAD_DIR / f"{uuid.uuid4().hex}_{pathlib.Path(files.filename).name}"
        size_bytes, sha256 = _stream_save_and_hash(files.file, path_to_store)
        
        file_row = FileModel(
            original_name=files.filename,
            stored_path=str(path_to_store),
            size_bytes=size_bytes,
            content_type=files.content_type,
            sha256=sha256,
            meta=metadata,
            table_name="",
        )
        session.add(file_row)
        session.commit()
        session.refresh(file_row)

        job_row = JobModel(
            file_id=file_row.id,
            status=JobStatus.PENDING,
            notify_email=notify_email,
            notify_webhook=notify_webhook,
        )
        session.add(job_row)
        session.commit()
        session.refresh(job_row)

        payload = {
            "jobId": job_row.id,
            "fileId": file_row.id,
            "path": file_row.stored_path,
            "sha256": file_row.sha256,
            "notify_email": job_row.notify_email,
            "notify_webhook": job_row.notify_webhook,
            "attempts": 0,
        }
        try:
            await app.state.publisher.publish_job(payload)
            job_row.status = JobStatus.QUEUED
            session.add(job_row)
            session.commit()
        except TypeError as e:
            print(f"Queue publish error: {str(e)}")
        except Exception as e:
            raise HTTPException(500, f"Queue unavailable: {str(e)}")

        res =  {
            "jobId": job_row.id,
            "fileId": file_row.id,
            "filename": file_row.original_name,
            "content_type": file_row.content_type,
            "size_bytes": file_row.size_bytes,
            "status": job_row.status,
        }
        return res        
    except Exception as e:
        raise HTTPException(500, f"File upload failed: {str(e)}")
    finally:
        files.file.close()
            
@app.get("/status/{jobId}", response_model=StatusResponse)
def get_status(jobId: str, session: Session = Depends(get_session)):
    job = session.get(JobModel, jobId)
    if not job:
        raise HTTPException(404, "Job not found")
    return {
        "jobId": job.id,
        "status": job.status,
        "attempts": job.attempts,
        "error_message": job.error_message,
    }