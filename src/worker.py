import json
import os
import random
import ssl
import time
from datetime import datetime, timezone

import boto3
import pg8000.dbapi
from botocore.exceptions import ClientError

from prompts import build_converse_payload

AWS_REGION = os.getenv("AWS_REGION", "us-east-2")
BEDROCK_REGION = os.getenv("BEDROCK_REGION", AWS_REGION)
DYNAMODB_RATE_TABLE = os.environ["DYNAMODB_RATE_TABLE"]
DLQ_QUEUE_URL = os.environ["DLQ_QUEUE_URL"]
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "us.amazon.nova-lite-v1:0")
MAX_BEDROCK_RPS = int(os.getenv("MAX_BEDROCK_RPS", "10"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))

dynamodb = boto3.client("dynamodb", region_name=AWS_REGION)
sqs = boto3.client("sqs", region_name=AWS_REGION)
bedrock = boto3.client("bedrock-runtime", region_name=BEDROCK_REGION)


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


def acquire_rolling_rate_slot() -> str:
    """Enforces <= MAX_BEDROCK_RPS attempts in any rolling 1000ms window across all workers."""
    pk = "global_bedrock_rolling_1s"
    while True:
        now_ms = int(time.time() * 1000)
        cutoff_ms = now_ms - 1000
        ttl_epoch = int(now_ms / 1000) + 120

        resp = dynamodb.get_item(TableName=DYNAMODB_RATE_TABLE, Key={"pk": {"S": pk}}, ConsistentRead=True)
        item = resp.get("Item")
        existing = [int(x["N"]) for x in item.get("ts_list", {}).get("L", [])] if item else []
        active = [ts for ts in existing if ts > cutoff_ms]

        if len(active) >= MAX_BEDROCK_RPS:
            wait_sec = max((active[0] + 1000 - now_ms) / 1000.0, 0.02) + random.uniform(0.01, 0.05)
            time.sleep(wait_sec)
            continue

        updated = active + [now_ms]
        updated_attr = {"L": [{"N": str(ts)} for ts in updated]}

        try:
            if item is None:
                dynamodb.put_item(
                    TableName=DYNAMODB_RATE_TABLE,
                    Item={"pk": {"S": pk}, "ts_list": updated_attr, "ttl_epoch": {"N": str(ttl_epoch)}},
                    ConditionExpression="attribute_not_exists(pk)",
                )
            else:
                dynamodb.update_item(
                    TableName=DYNAMODB_RATE_TABLE,
                    Key={"pk": {"S": pk}},
                    UpdateExpression="SET ts_list = :new_list, ttl_epoch = :ttl",
                    ConditionExpression="ts_list = :old_list",
                    ExpressionAttributeValues={
                        ":new_list": updated_attr,
                        ":old_list": item["ts_list"],
                        ":ttl": {"N": str(ttl_epoch)},
                    },
                )
            return datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds")
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                time.sleep(random.uniform(0.01, 0.04))
            else:
                raise


def classify_comment(comment_id: str, comment_text: str) -> tuple[dict, int]:
    payload = build_converse_payload(BEDROCK_MODEL_ID, comment_text)
    attempt_ts = acquire_rolling_rate_slot()
    print(f"[INFERENCE_ATTEMPT] {attempt_ts} | comment_id={comment_id}")

    start_ms = time.perf_counter()
    response = bedrock.converse(**payload)
    latency_ms = int((time.perf_counter() - start_ms) * 1000)

    if response.get("stopReason") != "end_turn":
        raise RuntimeError(f"Unexpected Bedrock stopReason: {response.get('stopReason')}")

    content_blocks = response["output"]["message"]["content"]
    raw_json_text = next(block["text"] for block in content_blocks if "text" in block)
    parsed = json.loads(raw_json_text)

    labels = {
        k: int(parsed[k])
        for k in ["toxic", "severe_toxic", "obscene", "threat", "insult", "identity_hate"]
    }
    if labels["severe_toxic"] == 1:
        labels["toxic"] = 1

    labels["requires_review"] = 1 if any(labels.values()) else 0
    labels["reasoning"] = str(parsed["reasoning"]).strip()
    return labels, latency_ms


def send_to_dlq(run_id: str, comment_id: str, reason: str):
    dlq_record = {
        "source_id": comment_id,
        "run_id": run_id,
        "status": "FAILED",
        "reason": reason,
        "failed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }
    sqs.send_message(QueueUrl=DLQ_QUEUE_URL, MessageBody=json.dumps(dlq_record))
    print(f"[DLQ] Sent source_id={comment_id} to DLQ: {reason}")


def lambda_handler(event, context):
    conn = get_db_connection()
    cur = conn.cursor()
    batch_item_failures = []

    try:
        for record in event.get("Records", []):
            msg_id = record["messageId"]
            receive_count = int(record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
            body = json.loads(record["body"])
            run_id = body["run_id"]
            comment_id = body["comment_id"]
            comment_text = body["comment_text"]

            try:
                result, latency_ms = classify_comment(comment_id, comment_text)

                cur.execute(
                    """
                    INSERT INTO classification_results (
                        run_id, comment_id,
                        toxic, severe_toxic, obscene, threat, insult, identity_hate,
                        requires_review, reasoning, model_id, latency_ms
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id, comment_id) DO NOTHING
                    """,
                    (
                        run_id,
                        comment_id,
                        result["toxic"],
                        result["severe_toxic"],
                        result["obscene"],
                        result["threat"],
                        result["insult"],
                        result["identity_hate"],
                        result["requires_review"],
                        result["reasoning"],
                        BEDROCK_MODEL_ID,
                        latency_ms,
                    ),
                )
                conn.commit()
            except Exception as err:
                conn.rollback()
                print(f"[ERROR] attempt={receive_count}/{MAX_RETRIES} comment_id={comment_id}: {err}")
                if receive_count >= MAX_RETRIES:
                    send_to_dlq(run_id, comment_id, str(err))
                else:
                    batch_item_failures.append({"itemIdentifier": msg_id})
    finally:
        cur.close()
        conn.close()

    return {"batchItemFailures": batch_item_failures}