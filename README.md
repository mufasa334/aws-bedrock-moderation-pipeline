# Jigsaw Toxic Comment Classification Pipeline (AWS & Bedrock)

An event-driven moderation and analytics pipeline built with Python, Amazon S3, Amazon SQS, AWS Lambda, Amazon DynamoDB, Amazon Bedrock (Amazon Nova Lite), and Amazon RDS (PostgreSQL).

---

## Architecture Overview

1. **Ingestion (`src/producer.py`):** Reads a UTF-8 CSV (`id`, `comment_text`), archives the raw batch and sampling manifest (`seed`, `selected_ids`) to Amazon S3, stores normalized source comments (and optional offline ground-truth labels) in PostgreSQL, strips all ground-truth labels to prevent data leakage, and streams sanitized payloads to Amazon SQS at a maximum rate of **10 events per rolling 1.0-second window**.
2. **Distributed Rate Limiting & Inference (`src/worker.py`):** Triggered by SQS with **Batch size = 1**, AWS Lambda acquires a slot in a global **rolling 1000ms sliding window** backed by Amazon DynamoDB conditional writes (`MAX_BEDROCK_RPS=10`), invokes Amazon Bedrock (`us.amazon.nova-lite-v1:0`) via the `converse()` API with strict JSON Schema output enforcement (`temperature=0.0`), and validates all six labels plus deterministic hierarchy rules (`severe_toxic = 1 -> toxic = 1`, `requires_review = 1` if any label is `1`).
3. **Persistence & Fault Isolation:** Validated classifications persist idempotently to PostgreSQL (`ON CONFLICT (run_id, comment_id) DO NOTHING`). Transient errors return `batchItemFailures` for SQS retry; records exceeding `MAX_RETRIES=3` publish a structured JSON record (`source_id`, `status`, `reason`) to `jigsaw-comments-dlq`.

*(See `docs/architecture-diagram.png` and `docs/architecture.md` for full service diagrams and design rationale.)*

---

## Setup & Run Instructions

### Prerequisites
* Python 3.12+
* AWS resources provisioned in `us-east-2` (S3 bucket, SQS standard queue + DLQ, DynamoDB table, RDS PostgreSQL instance, IAM execution role, and Bedrock model access)

### 1. Local Environment Setup
```bash
python -m venv .venv
# Windows (MSYS2 / Git Bash / PowerShell):
.venv\bin\pip install -r requirements.txt
# macOS / Linux:
# source .venv/bin/activate && pip install -r requirements.txt

cp .env.example .env
# Populate AWS credentials, S3_BUCKET_NAME, SQS_QUEUE_URL, DLQ_QUEUE_URL, and DB_* values in .env
