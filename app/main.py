from fastapi import FastAPI, File, UploadFile
from fastapi import HTTPException
import pathlib, shutil, uuid

app = FastAPI()

UPLOAD_DIR = pathlib.Path("uploads")
UPLOAD_DIR.mkdir(exist_ok=True)


@app.post("/upload")
def upload(files: UploadFile = File()):
    try:
        if files.content_type not in {"text/csv"}:
            raise HTTPException(400, "Unsupported file type")

        stored = UPLOAD_DIR / f"{uuid.uuid4().hex}_{files.filename}"
    
        with stored.open("wb") as out:
            shutil.copyfileobj(files.file, out)
        res = {"filename": stored.name, "content_type": files.content_type}
    except Exception as e:
        raise HTTPException(500, f"File upload failed: {str(e)}")
    finally:
        files.file.close()

    return res
            
@app.get("/status/{jobId}")
def get_status(jobId: str):
    return {"jobId": jobId, "status": "processing"}