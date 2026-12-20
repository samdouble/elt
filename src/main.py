#!/usr/bin/env python3

from __future__ import annotations

import gzip
import json
import logging
import os
import sys
import uuid
from datetime import UTC, datetime
from typing import Any

from bson import json_util
from pymongo import MongoClient
from smart_open import open as smart_open

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)


def _iso_utc(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat()


def _parse_iso(s: str) -> datetime:
    raw = s.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    return datetime.fromisoformat(raw)


def _truthy(name: str, default: bool = False) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def _env_required(key: str) -> str:
    v = os.environ.get(key, "").strip()
    if not v:
        log.error("Missing required environment variable: %s", key)
        sys.exit(2)
    return v


def state_key(prefix: str, database: str, collection: str) -> str:
    base = prefix.strip("/")
    safe_db = database.replace("/", "_")
    safe_coll = collection.replace("/", "_")
    return f"{base}/_state/{safe_db}__{safe_coll}.json"


def load_watermark(s3_bucket: str, state_s3_key: str) -> datetime | None:
    uri = f"s3://{s3_bucket}/{state_s3_key}"
    try:
        with smart_open(uri, "r", encoding="utf-8") as f:
            raw = f.read()
    except Exception as e:
        log.warning("No readable watermark state at %s (%s); starting fresh.", uri, e)
        return None

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        log.error("Invalid JSON in state file %s", uri)
        sys.exit(2)

    ws = data.get("max_watermark_iso")
    if not ws:
        log.error("State file %s missing max_watermark_iso", uri)
        sys.exit(2)
    return _parse_iso(str(ws))


def save_watermark(
    s3_bucket: str,
    state_s3_key: str,
    max_watermark: datetime,
    export_s3_key: str,
    doc_count: int,
) -> None:
    uri = f"s3://{s3_bucket}/{state_s3_key}"
    payload = {
        "max_watermark_iso": _iso_utc(max_watermark),
        "last_export_s3_key": export_s3_key,
        "last_doc_count": doc_count,
        "updated_at_iso": _iso_utc(datetime.now(UTC)),
    }
    body = json.dumps(payload, indent=2) + "\n"
    with smart_open(uri, "w", encoding="utf-8") as f:
        f.write(body)
    log.info("Wrote watermark state to %s", uri)


def main() -> None:
    mongo_uri = _env_required("MONGO_URI")
    database = _env_required("MONGO_DATABASE")
    collection_name = _env_required("MONGO_COLLECTION")
    s3_bucket = _env_required("S3_BUCKET")

    prefix = os.environ.get("S3_PREFIX", "mongodb-export").strip().strip("/")
    watermark_field = os.environ.get("WATERMARK_FIELD", "").strip()
    allow_full_scan = _truthy("ALLOW_FULL_SCAN", False)

    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if region:
        os.environ.setdefault("AWS_DEFAULT_REGION", region)

    run_id = str(uuid.uuid4())
    day = datetime.now(UTC).strftime("%Y-%m-%d")
    export_rel_key = f"{prefix}/{collection_name}/ingest_date={day}/{run_id}.ndjson.gz"
    export_uri = f"s3://{s3_bucket}/{export_rel_key}"

    client: MongoClient = MongoClient(mongo_uri)
    coll = client[database][collection_name]

    query: dict[str, Any]
    max_seen: datetime | None = None

    if watermark_field:
        state_key_path = state_key(prefix, database, collection_name)
        last = load_watermark(s3_bucket, state_key_path)
        if last is not None:
            query = {watermark_field: {"$gt": last}}
            log.info(
                "Incremental export where %s > %s",
                watermark_field,
                _iso_utc(last),
            )
        else:
            if not allow_full_scan:
                log.error(
                    "No watermark state found. Run once with ALLOW_FULL_SCAN=true "
                    "for an initial backfill, or verify S3_PREFIX / permissions."
                )
                sys.exit(2)
            query = {}
            log.warning(
                "FULL SCAN (no prior watermark): collection=%s.%s",
                database,
                collection_name,
            )
    else:
        if not allow_full_scan:
            log.error(
                "Set WATERMARK_FIELD for incremental runs, or ALLOW_FULL_SCAN=true.",
            )
            sys.exit(2)
        query = {}
        log.warning(
            "FULL SCAN (WATERMARK_FIELD unset): collection=%s.%s",
            database,
            collection_name,
        )

    cursor = coll.find(query, no_cursor_timeout=True)

    doc_count = 0
    try:
        with smart_open(export_uri, "wb") as raw_out:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz:
                for doc in cursor:
                    line = json_util.dumps(doc) + "\n"
                    gz.write(line.encode("utf-8"))
                    doc_count += 1

                    if watermark_field:
                        val = doc.get(watermark_field)
                        if isinstance(val, datetime):
                            if max_seen is None or val > max_seen:
                                max_seen = val
    finally:
        cursor.close()
        client.close()

    log.info("Exported %s documents to %s", doc_count, export_uri)

    if watermark_field:
        if doc_count == 0:
            log.info("No documents exported; leaving prior watermark unchanged.")
            return
        if max_seen is None:
            log.error(
                "Watermark field %r missing on exported docs; cannot advance state.",
                watermark_field,
            )
            sys.exit(2)
        save_watermark(
            s3_bucket,
            state_key(prefix, database, collection_name),
            max_seen,
            export_rel_key,
            doc_count,
        )


if __name__ == "__main__":
    main()
