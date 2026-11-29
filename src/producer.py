import argparse
import csv
import io
import json
import os
import random
import ssl
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pg8000.dbapi
from dotenv import load_dotenv

from prompts import PROMPT_VERSION

load_dotenv()

LABEL_COLS = ["toxic", "severe_toxic", "obscene", "threat", "insult", "identity_hate"]


def get_db_connection():
    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE
    return pg8000.dbapi.connect(
        host=os.environ["DB_HOST"],
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        ssl_context=ssl_ctx,
    )


def init_schema(conn):
    schema_path = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"
    sql_text = schema_path.read_text(encoding="utf-8")
    cur = conn.cursor()
    for statement in sql_text.split(";"):
        stmt = statement.strip()
        if stmt:
            cur.execute(stmt)
    conn.commit()
    cur.close()
    print("[OK] PostgreSQL schema verified.")


def load_dataset(csv_path: str, sample_size: int | None, seed: int) -> tuple[list[dict], str]:
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"Input CSV not found: {path}")

    with open(path, mode="r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    # Deduplicate by comment id while preserving distinct IDs even if text matches
    seen_ids = set()
    unique_rows = []
    for r in rows:
        cid = str(r["id"]).strip()
        if cid and cid not in seen_ids:
            seen_ids.add(cid)
            unique_rows.append(r)

    if sample_size is not None and sample_size < len(unique_rows):
        rng = random.Random(seed)
        sampled = rng.sample(unique_rows, k=sample_size)
        return sampled, path.name

    return unique_rows, path.name


def has_valid_labels(row: dict) -> bool:
    for col in LABEL_COLS:
        val = str(row.get(col, "")).strip()
        if val not in ("0", "1"):
            return False
    return True


def run_producer(csv_path: str, sample_size: int | None, seed: int, max_input_rps: int = 10):
    region = os.getenv("AWS_REGION", "us-east-2")
    s3 = boto3.client("s3", region_name=region)
    sqs = boto3.client("sqs", region_name=region)

    bucket = os.environ["S3_BUCKET_NAME"]
    queue_url = os.environ["SQS_QUEUE_URL"]
    model_id = os.getenv("BEDROCK_MODEL_ID", "us.amazon.nova-lite-v1:0")

    rows, source_name = load_dataset(csv_path, sample_size, seed)
    run_id = f"run-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    selected_ids = [str(r["id"]).strip() for r in rows]

    # 1. Archive raw batch snapshot + selected IDs/seed manifest to S3
    csv_buffer = io.StringIO()
    fieldnames = list(rows[0].keys()) if rows else ["id", "comment_text"]
    writer = csv.DictWriter(csv_buffer, fieldnames=fieldnames, quoting=csv.QUOTE_NONNUMERIC)
    writer.writeheader()
    writer.writerows(rows)

    s3.put_object(
        Bucket=bucket,
        Key=f"raw-batches/{run_id}/{source_name}",
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    s3.put_object(
        Bucket=bucket,
        Key=f"raw-batches/{run_id}/manifest.json",
        Body=json.dumps({"run_id": run_id, "seed": seed, "count": len(selected_ids), "selected_ids": selected_ids}, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"[OK] Archived batch & manifest (seed={seed}, count={len(rows)}) to s3://{bucket}/raw-batches/{run_id}/")

    # 2. Insert run metadata, normalized comments, and optional ground-truth labels into RDS
    conn = get_db_connection()
    init_schema(conn)
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO pipeline_runs (run_id, dataset_source, random_seed, sample_size, model_id, prompt_version)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (run_id, source_name, seed, len(rows), model_id, PROMPT_VERSION),
    )

    gt_count = 0
    for row in rows:
        cid = str(row["id"]).strip()
        ctext = str(row["comment_text"])
        cur.execute(
            """
            INSERT INTO comments (comment_id, comment_text)
            VALUES (%s, %s)
            ON CONFLICT (comment_id) DO NOTHING
            """,
            (cid, ctext),
        )
        if has_valid_labels(row):
            cur.execute(
                """
                INSERT INTO ground_truth_labels (comment_id, toxic, severe_toxic, obscene, threat, insult, identity_hate)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (comment_id) DO NOTHING
                """,
                (cid, *(int(row[c]) for c in LABEL_COLS)),
            )
            gt_count += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"[OK] Saved {len(rows)} comments ({gt_count} with ground-truth labels) to RDS.")

    # 3. Stream sanitized events to SQS enforcing <= 10 events per rolling 1.0-second window
    rolling_window = deque()
    for idx, row in enumerate(rows, start=1):
        now_mono = time.monotonic()
        while rolling_window and (now_mono - rolling_window[0]) >= 1.0:
            rolling_window.popleft()

        if len(rolling_window) >= max_input_rps:
            sleep_for = 1.0 - (now_mono - rolling_window[0]) + 0.005
            if sleep_for > 0:
                time.sleep(sleep_for)
            now_mono = time.monotonic()
            while rolling_window and (now_mono - rolling_window[0]) >= 1.0:
                rolling_window.popleft()

        clean_payload = {
            "run_id": run_id,
            "comment_id": str(row["id"]).strip(),
            "comment_text": str(row["comment_text"]),
        }
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(clean_payload))
        rolling_window.append(time.monotonic())
        ts_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        print(f"[INGEST {idx}/{len(rows)}] {ts_utc} | comment_id={clean_payload['comment_id']}")

    print(f"[OK] Finished streaming {len(rows)} sanitized events under run_id={run_id}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream Jigsaw comments to SQS under a rolling 1s rate limit.")
    parser.add_argument("--input", required=True, help="Path to UTF-8 CSV containing id and comment_text")
    parser.add_argument("--sample-size", type=int, default=None, help="Random sample size without replacement (omit to process all rows)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducible sampling")
    parser.add_argument("--max-rps", type=int, default=10, help="Max input events per rolling 1-second window")
    args = parser.parse_args()
    run_producer(csv_path=args.input, sample_size=args.sample_size, seed=args.seed, max_input_rps=args.max_rps)