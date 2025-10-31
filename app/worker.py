import os
import asyncio
import csv, json, time
from datetime import datetime

import aio_pika
from sqlmodel import Session

from db import engine, init_db
from models import Job as JobModel, File as FileModel, StudentsRecord
from enums import JobStatus

from notify import send_email

from dotenv import load_dotenv
load_dotenv()

import os
RABBIT_URL = os.getenv("RABBIT_URL")

EXCHANGE = "fpns"
ROUTING_KEY = "jobs.created"
QUEUE = "fpns.jobs"

MAX_ATTEMPTS = 3
PREFETCH = 8


async def handle_message(message: aio_pika.IncomingMessage):
    """Process a job message from the queue."""
    try:
        payload = json.loads(message.body.decode("utf-8", errors="replace"))
    except Exception:
        print(f"[worker] Error in getting payload; dropping: {message}")
        await message.ack()
        return

    job_id = payload.get("jobId")
    if not job_id:
        print("[worker] missing jobId; dropping")
        await message.ack()
        return
    print(f"[worker] received job {job_id}")

    # Process
    try:
        with Session(engine) as session:
            job = session.get(JobModel, job_id)
            if not job:
                print(f"[worker] job {job_id} not found; acking")
                await message.ack()
                return

            # skipping terminal jobs
            if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
                print(f"[worker] job {job_id} already terminal: {job.status}")
                await message.ack()
                return

            if job.attempts >= MAX_ATTEMPTS:
                job.status = JobStatus.FAILED
                job.error_message = f"Max attempts reached ({job.attempts})"
                job.finished_at = datetime.utcnow()
                session.add(job); session.commit()
                print(f"[worker] job {job_id} failed: max attempts")
                await message.ack()
                return

            # execute job
            job.status = JobStatus.RUNNING
            job.attempts += 1
            job.started_at = job.started_at or datetime.utcnow()
            session.add(job); session.commit(); session.refresh(job)
            print(f"[worker] job {job_id} -> RUNNING (attempt {job.attempts})")

            file = session.get(FileModel, job.file_id)
            if not file:
                job.status = JobStatus.FAILED
                job.error_message = "File metadata not found"
                job.finished_at = datetime.utcnow()
                session.add(job); session.commit()
                print(f"[worker] job {job_id} failed: file not found")
                await message.ack()
                if job.notify_email:
                    # TODO: validate email format
                    processing_time = (job.finished_at - job.started_at).total_seconds()
                    send_email(
                        to=job.notify_email,
                        job_msg=f"\n{job.status} : {job.error_message}\n"+
                        f"Processing time {processing_time:.4f} seconds."
                    )
                return
            
            # Validating metadata of the form 
            # fields are all the fields present in the CSV
            # required_fields are the fields that must be extracted from each row
            # {"fields":"enrollment_id,firstname,lastname,phone,address,dob,final_percentage, passing_year", "required_fields": "enrollment_id, firstname, lastname, final_percentage, passing_year"}
            if not file.meta:
                raise ValueError("File metadata missing")
            try:
                metadata = json.loads(file.meta)
            except Exception as e:
                raise ValueError(f"File metadata invalid JSON: {e}")

            if not metadata or 'fields' not in metadata:
                raise ValueError("File metadata missing 'fields' information")
            if 'required_fields' not in metadata:
                raise ValueError("File metadata missing 'required_fields' information")
            
            # CSV Processing
            total_rows = 0
            inserted = 0
            
            required = [ field.strip() for field in metadata['required_fields'].split(",")]

            
            with open(file.stored_path, "r", newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)

                header = list(reader.fieldnames) or []
                for col in required:
                    if col not in header:
                        raise ValueError(f"Missing required columns: {col}")

                batch: list[StudentsRecord] = []
                BATCH_SIZE = 500
                rows_skipped = 0
                for row in reader:
                    total_rows += 1
                    if any((not (row.get(field) or "").strip() for field in required)):
                        rows_skipped+=1
                        continue

                    try:
                        final_percentage = float((row.get("final_percentage") or "").strip())
                    except ValueError:
                        rows_skipped += 1
                        continue

                    batch.append(StudentsRecord(
                        enrollment_id=row.get("enrollment_id").strip(),
                        source_file_id=file.id,
                        firstname=row.get("firstname").strip(),
                        lastname=row.get("lastname").strip(),
                        final_percentage=final_percentage,
                        passing_year=row.get("passing_year").strip(),
                    ))
                    if len(batch) >= BATCH_SIZE:
                        inserted += _upsert_batch(session, batch)
                        batch.clear()

                if batch:
                    inserted += _upsert_batch(session, batch)

            job.status = JobStatus.SUCCEEDED
            job.error_message = None
            job.finished_at = datetime.utcnow()
            session.add(job); session.commit()
            print(f"[worker] job {job_id} SUCCEEDED (rows={total_rows}, inserted={inserted} skipped={rows_skipped})")
            print(f"[worker] error_rate : {rows_skipped / total_rows*100:.2f}%")
            processing_time = (job.finished_at - job.started_at).total_seconds()
            print(f"[worker] job {job_id} processing time {processing_time:.4f} seconds")
            file.table_name = "student_record"
            session.add(file); session.commit()
            if job.notify_email:
                # TODO: validate email format
                send_email(
                    to=job.notify_email,
                    job_msg=f"{job.status}: job {job_id} SUCCEEDED (" +
                    f"rows={total_rows}, inserted={inserted}\nRows skipped " +
                    f"due to missing required fields: {rows_skipped}\nError "+
                    "rate for processed data: "+
                    f"{rows_skipped / total_rows*100:.2f}%\nProcessing time "+
                    f"{processing_time:.4f} seconds."
                )
        await message.ack()
    except ValueError as e:
        with Session(engine) as session:
            job = session.get(JobModel, job_id)
            if job:
                job.status = JobStatus.FAILED
                job.error_message = str(e)
                job.finished_at = datetime.utcnow()
                session.add(job); session.commit()
        print(f"[worker] job {job_id} FAILED (permanent): {e}")
        await message.ack()
    except Exception as e:
        # transient failure → requeue if attempts remain
        print(f"[worker] job {job_id} transient error: {e}. Requeuing.")
        await message.nack(requeue=True)

def _upsert_batch(session: Session, batch: list[StudentsRecord]) -> int:
    inserted = 0
    try:
        for rec in batch:
            session.add(rec)
        session.commit()
        inserted = len(batch)
    except Exception:
        session.rollback()
        return 0
    return inserted

async def main():
    conn = await aio_pika.connect_robust(RABBIT_URL)
    ch = await conn.channel()
    await ch.set_qos(prefetch_count=PREFETCH)
    ex = await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    q = await ch.declare_queue(QUEUE, durable=True)
    await q.bind(ex, ROUTING_KEY)
    await q.consume(handle_message, no_ack=False)
    print("[worker] started. Waiting for messages...")
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        await ch.close()
        await conn.close()

if __name__ == "__main__":
    init_db()
    asyncio.run(main())
