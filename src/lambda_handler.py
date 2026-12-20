from __future__ import annotations

import json
import logging
import os
import shutil
import tarfile
import tempfile
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError

from mongo_snowflake_pipeline import (
    MongoLoadResult,
    SyncConfig,
    elt_secret_from_json,
    mongo_database_from_uri,
    run_mongo_to_snowflake,
    sync_config_from_json,
)
from structured_logging import bind_request_id, clear_request_id, configure_logging

configure_logging()
log = logging.getLogger(__name__)

S3_PREFIX = "dlt-pipeline-state"
STATE_KEY = "dlt_pipeline_state.tar.gz"
_DLT_NORMALIZED_DIR = Path("load") / "normalized"


def _get_secret(client: Any, secret_arn: str) -> str:
    resp = client.get_secret_value(SecretId=secret_arn)
    s = resp.get("SecretString")
    if not isinstance(s, str) or not s:
        raise RuntimeError(f"Secret {secret_arn} has no SecretString")
    return s


def _state_s3_uri() -> tuple[str, str]:
    bucket = os.environ["S3_BUCKET"].strip()
    prefix = os.environ.get("S3_PREFIX", "mongodb-export").strip().strip("/")
    key = f"{prefix}/{S3_PREFIX}/{STATE_KEY}"
    return bucket, key


def _download_state_if_present(s3: Any, bucket: str, key: str, dest_dir: Path) -> None:
    try:
        s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            log.info(
                "No existing pipeline state at s3://%s/%s (first run)",
                bucket,
                key,
                extra={
                    "event": "pipeline_state_missing",
                    "bucket": bucket,
                    "key": key,
                },
            )
            return
        raise
    tmp = tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False)
    tmp.close()
    try:
        s3.download_file(bucket, key, tmp.name)
        with tarfile.open(tmp.name, "r:gz") as tf:
            tf.extractall(dest_dir, filter="data")
        _ensure_dlt_package_dirs(dest_dir)
        log.info(
            "Restored dlt state from s3://%s/%s",
            bucket,
            key,
            extra={
                "event": "pipeline_state_restored",
                "bucket": bucket,
                "key": key,
            },
        )
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def _reserve_ms() -> int:
    raw = os.environ.get("BATCH_RESERVE_MS", "180000").strip()
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError("BATCH_RESERVE_MS must be a positive integer") from exc
    if value < 1:
        raise RuntimeError("BATCH_RESERVE_MS must be a positive integer")
    return value


def _remaining_ms(context: Any) -> int | None:
    getter = getattr(context, "get_remaining_time_in_millis", None)
    if not callable(getter):
        return None
    remaining = getter()
    if isinstance(remaining, bool) or not isinstance(remaining, (int, float)):
        return None
    return int(remaining)


def _another_batch(context: Any) -> bool:
    remaining = _remaining_ms(context)
    if remaining is None:
        return False
    return remaining > _reserve_ms()


def _commit_state(s3: Any, bucket: str, key: str, src_dir: Path) -> None:
    if any(src_dir.iterdir()):
        _upload_state(s3, bucket, key, src_dir)


def _ensure_dlt_package_dirs(pipelines_root: Path) -> None:
    """Recreate load/normalized when an older archive dropped the empty folder."""
    for pipeline_dir in pipelines_root.iterdir():
        if not pipeline_dir.is_dir():
            continue
        parent = pipeline_dir / _DLT_NORMALIZED_DIR.parent
        if parent.is_dir():
            (pipeline_dir / _DLT_NORMALIZED_DIR).mkdir(exist_ok=True)


def _upload_state(s3: Any, bucket: str, key: str, src_dir: Path) -> None:
    tmp = tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False)
    tmp.close()
    try:
        with tarfile.open(tmp.name, "w:gz") as tf:
            for path in sorted(src_dir.rglob("*")):
                arc = path.relative_to(src_dir).as_posix()
                if path.is_file():
                    tf.add(path, arcname=arc)
                elif path.is_dir() and not any(path.iterdir()):
                    tf.add(path, arcname=arc, recursive=False)
        s3.upload_file(tmp.name, bucket, key)
        log.info(
            "Uploaded dlt state to s3://%s/%s",
            bucket,
            key,
            extra={
                "event": "pipeline_state_uploaded",
                "bucket": bucket,
                "key": key,
            },
        )
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def _sync_config_from_env() -> SyncConfig:
    raw = os.environ.get("CONFIG", "").strip()
    if not raw:
        raise RuntimeError("Missing required environment variable: CONFIG")
    return sync_config_from_json(raw)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    bind_request_id(context)
    try:
        return _run_handler(event, context)
    except Exception:
        log.exception(
            "Pipeline failed",
            extra={"event": "pipeline_failed"},
        )
        raise
    finally:
        clear_request_id()


def _run_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    sync = _sync_config_from_env()
    source = str(event.get("source", "unknown"))
    log.info(
        "Pipeline started",
        extra={
            "event": "pipeline_started",
            "source": source,
            "collections": [spec.name for spec in sync.collections],
        },
    )

    sm = boto3.client("secretsmanager")
    s3 = boto3.client("s3")

    secret_arn = os.environ["SECRET_ARN"]
    secret = elt_secret_from_json(_get_secret(sm, secret_arn))
    mongo_uri = secret.mongo_url
    mongo_database = mongo_database_from_uri(mongo_uri)
    snowflake_creds = secret.snowflake

    bucket, state_key = _state_s3_uri()

    pipelines_root = Path("/tmp/dlt-pipelines-root")
    if pipelines_root.exists():
        shutil.rmtree(pipelines_root)
    pipelines_root.mkdir(parents=True, exist_ok=True)

    _download_state_if_present(s3, bucket, state_key, pipelines_root)

    committed = False

    def should_continue() -> bool:
        if not committed:
            return True
        remaining = _remaining_ms(context)
        if remaining is None:
            return True
        return remaining > _reserve_ms()

    def commit_batch() -> None:
        nonlocal committed
        committed = True
        _commit_state(s3, bucket, state_key, pipelines_root)

    synced: dict[str, int] = {}
    more = True
    while more:
        loaded: MongoLoadResult = run_mongo_to_snowflake(
            mongo_uri=mongo_uri,
            mongo_database=mongo_database,
            collections=sync.collections,
            snowflake_creds=snowflake_creds,
            snowflake_dataset=os.environ.get("SNOWFLAKE_DATASET", "mongo_raw"),
            pipelines_dir=str(pipelines_root),
            on_batch_committed=commit_batch,
            should_continue=should_continue,
        )
        for name, count in loaded.documents.items():
            synced[name] = synced.get(name, 0) + count
        more = loaded.more
        if more and not _another_batch(context):
            log.info(
                "Mongo backlog remains; leaving it for the next run "
                "so this one can finish",
                extra={"event": "pipeline_backlog_deferred"},
            )
            break

    if any(pipelines_root.iterdir()):
        _upload_state(s3, bucket, state_key, pipelines_root)
    else:
        log.warning(
            "Expected pipeline state missing under %s; skipping upload",
            pipelines_root,
            extra={
                "event": "pipeline_state_upload_skipped",
                "path": str(pipelines_root),
            },
        )

    collections = [{"name": name, "documents": count} for name, count in synced.items()]
    documents = sum(synced.values())
    log.info(
        "Pipeline completed",
        extra={
            "event": "pipeline_completed",
            "ok": True,
            "source": source,
            "collections": collections,
            "documents": documents,
            "backlog": more,
        },
    )

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "ok": True,
                "event": source,
                "collections": collections,
            }
        ),
    }


if __name__ == "__main__":
    handler({}, {})
