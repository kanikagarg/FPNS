# FPNS
Creating a Scalable File Processing & Notification Service  

## Scenario  
A backend service that allows users to upload CSV files (with 
user data) and triggers asynchronous processing of those files to:  
1. Validate the data. 
2. Store valid records in the database. 
3. Notify the user when processing is complete(via email or webhook).  

## Requirements  
 * Expose a REST API
   * POST/upload→Upload a CSVfile (storefilemetadatainDB).
   * GET/status/{jobId}→Check processing status.
 * Use a message queue (e.g., RabbitMQ, Kafka, SQS) for asynchronous processing. 	
 * The worker should:
   * Handle retries for transient failures.
   * Track metrics(e.g.,processing time,error rate).
* Handle large files efficiently (streaming, not full in-memory).

# Add environment variables in .env file or through bash command
```bash
export RABBIT_URL=amqp://guest:guest@localhost:5672/
export DATABASE_URL="sqlite:///./fpns.db"
export password="<set your google application password here>"
```

# Dependency
- Docker

### To start a local redis server

```
docker compose up -d
```

Steps to Run the application
- Run the docker container for redis
- Start the FastAPI Server
- Start the worker by executing `worker.py`

# Constraints
- Currently handle only one csv file
- Currently caters to only StudentsRecord files with fixed fields, can be made dynamic.
