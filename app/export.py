import json
import os
from datetime import UTC, datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from app.common import log
from app.storage import connect, lock_day

BUCKET = "movie-analytics"


class NoMetrics(Exception):
    pass


def s3_client():
    return boto3.client(
        "s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "cinema"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "cinema_demo"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      connect_timeout=3, read_timeout=8, retries={"total_max_attempts": 2})
    )


def ensure_bucket(client):
    try:
        client.head_bucket(Bucket=BUCKET)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        try:
            client.create_bucket(Bucket=BUCKET)
        except ClientError as create_error:
            if create_error.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise


def export_day(day):
    key = f"daily/{day.isoformat()}/aggregates.json"
    try:
        with connect() as conn:
            lock_day(conn, day)
            rows = conn.execute(
                "SELECT metric_name, dimension, value, computed_at FROM daily_metrics "
                "WHERE metric_date = %s ORDER BY metric_name, dimension", (day,)
            ).fetchall()
            if not rows:
                raise NoMetrics(day)
            metrics = [
                {"metric_name": name, "dimension": dimension, "value": value,
                 "computed_at": stamp.astimezone(UTC).isoformat()}
                for name, dimension, value, stamp in rows
            ]
            body = json.dumps({"date": day.isoformat(), "metrics": metrics},
                              ensure_ascii=False, allow_nan=False, indent=2).encode()
            client = s3_client()
            ensure_bucket(client)
            client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")
            if day < datetime.now(UTC).date():
                conn.execute("DELETE FROM export_queue WHERE metric_date = %s", (day,))
            else:
                conn.execute("UPDATE export_queue SET available_on = %s::date + 1 WHERE metric_date = %s",
                             (day, day))
    except NoMetrics:
        raise
    except Exception:
        log.exception("export failed date=%s", day)
        raise
    log.info("exported date=%s rows=%d key=%s", day, len(metrics), key)
    return {"date": day, "rows": len(metrics), "key": key}


def request_export(day):
    with connect() as conn:
        lock_day(conn, day)
        if not conn.execute("SELECT 1 FROM daily_metrics WHERE metric_date = %s LIMIT 1", (day,)).fetchone():
            raise NoMetrics(day)
        conn.execute(
            "INSERT INTO export_queue (metric_date, available_on) VALUES (%s, %s) "
            "ON CONFLICT (metric_date) DO UPDATE SET available_on = EXCLUDED.available_on",
            (day, datetime.now(UTC).date())
        )
    return export_day(day)


def export_pending():
    today = datetime.now(UTC).date()
    with connect() as conn:
        days = conn.execute(
            "SELECT metric_date FROM export_queue WHERE available_on <= %s ORDER BY metric_date", (today,)
        ).fetchall()
    for (day,) in days:
        try:
            export_day(day)
        except Exception:
            break
