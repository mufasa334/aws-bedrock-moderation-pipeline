# System Architecture Design — Jigsaw Toxic Comment Classification Pipeline

## 1. Overview & Data Flow
This pipeline ingests a deterministic random sample ($\ge 100$ records without replacement) from Kaggle's Jigsaw `train.csv`, strips all six ground-truth label columns to prevent data leakage, and classifies each comment across six binary toxicity categories (`toxic`, `severe_toxic`, `obscene`, `threat`, `insult`, `identity_hate`) plus a deterministic `requires_review` flag.

![Architecture Diagram](./architecture-diagram.png)

### End-to-End Execution Flow
1. **Ingestion & Local Throttling (`src/producer.py`):** Reads `train.csv`, strips ground-truth labels, uploads the run seed and sampled ID manifest to **Amazon S3**, and publishes one JSON message per comment to **Amazon SQS** using an in-memory `collections.deque` sliding window log ($\le 10$ events per rolling $1.0\text{s}$).
2. **Asynchronous Buffering (`SQS Main Queue` + `DLQ`):** Decouples producer ingress from downstream LLM inference latency using `batch_size = 1` per Lambda invocation. Poison messages or repeated validation/API failures exceeding `maxReceiveCount = 4` route automatically to an **SQS Dead Letter Queue (DLQ)** and are logged with `source_id`, `status`, and `reason`.
3. **Global Rate Limiting (`Amazon DynamoDB`):** Before every **AWS Bedrock** inference call (including retries), concurrent Lambda workers query and write millisecond timestamps in a shared DynamoDB partition (`ConsistentRead=True`, auto-cleaned via TTL) to enforce a global ceiling of $\le 10$ inference attempts per rolling $1.0\text{s}$.
4. **LLM Inference & Deterministic Validation (`AWS Lambda` + `Bedrock`):** Wraps untrusted comment text in `<comment>` XML delimiters, invokes **Claude Haiku 4.5** (`us.anthropic.claude-haiku-4-5-20251001-v1:0`) via Bedrock's unified `converse()` API (`temperature=0.0`, native JSON Schema enforcement), verifies `stopReason`, and enforces business rules in Python (`severe_toxic = 1` $\implies$ `toxic = 1`; `requires_review = 1` if any label is `1`).
5. **Relational Persistence (`Amazon RDS PostgreSQL`):** Persists only validated, successful classifications into two normalized tables (`comments` and `classification_results`) using `UNIQUE (run_id, comment_id)` with `ON CONFLICT DO NOTHING` to guarantee idempotency across SQS at-least-once deliveries while supporting repeatable multi-run analytics.

---

## 2. Service Selection & Architectural Trade-Offs

| Component | AWS Service | Why Chosen Over Alternatives |
| :--- | :--- | :--- |
| **Compute** | **AWS Lambda** (`python3.13`) | Serverless event-driven execution scales automatically with queue depth and costs $0 when idle, avoiding the fixed hourly cost and OS maintenance of an always-on **EC2** instance or **ECS** cluster. |
| **Queue & Error Isolation** | **Amazon SQS** (Standard + DLQ) | Native Lambda event-source integration (`batch_size=1`), built-in retry tracking via `maxReceiveCount`, and zero broker management compared to self-hosted **RabbitMQ** or **Amazon MSK (Kafka)**, which would add unnecessary cluster overhead and cost for bursty batches. |
| **Global Rate Limiter** | **Amazon DynamoDB** | Provides single-digit millisecond strongly consistent reads (`ConsistentRead=True`) and native **Time-to-Live (TTL)** automatic row expiration without provisioning a VPC-bound **ElastiCache (Redis)** cluster. |
| **LLM Inference** | **AWS Bedrock** (`Claude Haiku 4.5` via `converse()`) | Keeps all inference inside AWS IAM boundaries using account credits, offers a unified `converse()` API for easy model swapping, and supports native `outputConfig.textFormat` JSON Schema constrained decoding (eliminating malformed JSON retries). |
| **Relational Analytics** | **Amazon RDS** (PostgreSQL `db.t4g.micro`) | Enforces foreign keys, `CHECK` constraints (`0`/`1`), and `UNIQUE (run_id, comment_id)` idempotency at the database layer while supporting full SQL joins and aggregations required for reporting—unlike **S3 + Athena** or **DynamoDB** alone, which lack native relational foreign keys. |
| **Artifact & Audit Storage** | **Amazon S3** | Durable, low-cost object storage for immutable run manifests (seed + sampled IDs) and structured failure audit logs (`source_id`, `status`, `reason`). |
