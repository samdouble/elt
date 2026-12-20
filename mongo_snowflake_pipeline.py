from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote_plus

import dlt
from bson import ObjectId, json_util
from dlt.destinations import snowflake as snowflake_destination
from pymongo import MongoClient

log = logging.getLogger(__name__)


def _parse_iso(value: str) -> datetime:
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    parsed = datetime.fromisoformat(raw)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _date_extended_to_iso(raw: Any) -> str:
    """Turn a BSON Extended JSON ``$date`` payload into a UTC ISO-8601 string."""
    if isinstance(raw, str):
        return _parse_iso(raw).isoformat()
    if isinstance(raw, dict) and "$numberLong" in raw:
        millis = int(raw["$numberLong"])
        return datetime.fromtimestamp(millis / 1000, tz=UTC).isoformat()
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return datetime.fromtimestamp(raw / 1000, tz=UTC).isoformat()
    raise TypeError(f"Unsupported $date value: {raw!r}")


def _plain_extended_json(value: Any) -> Any:
    """Replace Extended JSON ``$oid`` and ``$date`` with str and ISO-8601."""
    if isinstance(value, list):
        return [_plain_extended_json(item) for item in value]
    if isinstance(value, dict):
        if set(value) == {"$oid"} and isinstance(value["$oid"], str):
            return value["$oid"]
        if set(value) == {"$date"}:
            return _date_extended_to_iso(value["$date"])
        return {key: _plain_extended_json(item) for key, item in value.items()}
    return value


def _omit_path(value: Any, parts: tuple[str, ...]) -> None:
    """Drop ``parts`` from a document, including the same path inside arrays."""
    if not parts:
        return
    if isinstance(value, list):
        for item in value:
            _omit_path(item, parts)
        return
    if not isinstance(value, dict):
        return
    head, *rest = parts
    if not rest:
        value.pop(head, None)
        return
    if head in value:
        _omit_path(value[head], tuple(rest))


def _omit_fields(doc: dict[str, Any], fields: list[str]) -> dict[str, Any]:
    """Drop configured fields before a document is written to Snowflake."""
    for name in fields:
        _omit_path(doc, tuple(name.split(".")))
    return doc


def _normalize_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Make Mongo documents JSON-friendly for Snowflake.

    ObjectIds become strings. Datetimes become UTC ISO-8601 strings so dlt's
    incremental cursor and Snowflake both see a comparable timestamp.
    """
    raw = json.loads(json_util.dumps(doc))
    if not isinstance(raw, dict):
        raise TypeError("Expected Mongo document to normalize to a dict")
    plain = _plain_extended_json(raw)
    if not isinstance(plain, dict):
        raise TypeError("Expected Mongo document to normalize to a dict")
    return plain


def _user_collection_names(database: Any) -> list[str]:
    """Regular and time-series collections, skipping views and system collections."""
    names: list[str] = []
    for info in database.list_collections():
        if not isinstance(info, dict):
            continue
        name = info.get("name")
        if not isinstance(name, str) or not name or name.startswith("system."):
            continue
        if info.get("type") == "view":
            continue
        names.append(name)
    return sorted(names)


_DEFAULT_PRIMARY_KEYS = ["_id"]


@dataclass(frozen=True)
class CollectionSync:
    """One collection, its page cursor, omitted fields, and merge keys."""

    name: str
    cursor_fields: list[str]
    omit_fields: list[str] = dataclass_field(default_factory=list)
    primary_keys: list[str] = dataclass_field(
        default_factory=lambda: list(_DEFAULT_PRIMARY_KEYS)
    )


@dataclass(frozen=True)
class SyncConfig:
    """Collections to load, each with its own cursor."""

    collections: list[CollectionSync]


@dataclass(frozen=True)
class EltSecret:
    """Mongo URL and Snowflake credentials from the ELT Secrets Manager JSON."""

    mongo_url: str
    snowflake: dict[str, str]


_CURSOR_FIELD = re.compile(r"^[^\s.$]+(?:\.[^\s.$]+)*$")


def _omit_field_names(fields: Any, *, source: str) -> list[str]:
    if fields is None:
        return []
    if not isinstance(fields, list):
        raise ValueError(f"{source} must be a list of field names")
    if not fields:
        return []
    return _cursor_field_names(fields, source=source)


def _cursor_field_names(fields: Any, *, source: str) -> list[str]:
    if not isinstance(fields, list) or not fields:
        raise ValueError(f"{source} must be a non-empty list of field names")
    names: list[str] = []
    seen: set[str] = set()
    for item in fields:
        if not isinstance(item, str):
            raise ValueError(f"{source} must contain field names")
        name = item.strip()
        if not _CURSOR_FIELD.fullmatch(name):
            raise ValueError(
                f"{source} field {item!r} must be a non-empty name without whitespace"
            )
        if name in seen:
            raise ValueError(f"{source} lists field {name!r} more than once")
        seen.add(name)
        names.append(name)
    return names


def _primary_key_names(fields: Any, *, source: str) -> list[str]:
    if fields is None:
        return list(_DEFAULT_PRIMARY_KEYS)
    return _cursor_field_names(fields, source=source)


def _omit_drops_primary_key(
    omit_fields: list[str], primary_keys: list[str]
) -> str | None:
    for omitted in omit_fields:
        for key in primary_keys:
            if key == omitted or key.startswith(f"{omitted}."):
                return omitted
    return None


def sync_config_from_json(raw: str) -> SyncConfig:
    """Parse ``CONFIG``.

    Expected JSON::

        {
          "collections": [
            {"name": "events", "cursor": ["updatedAt", "_id"]},
            {
              "name": "users",
              "cursor": ["updatedAt", "_id"],
              "omit": ["loginOtpHash", "apiKeys.key"],
              "primary_keys": ["_id"]
            }
          ]
        }

    ``cursor`` is the ordered list of fields that page that collection.
    The collection needs an ascending index on those fields, in that order.
    ``omit`` lists fields to drop from each loaded document. A dotted name
    drops that path, including the same path inside arrays. Omit it to load
    every field.
    ``primary_keys`` lists the columns dlt merges on. Omit it to merge on
    ``_id``.
    """
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError("CONFIG is not valid JSON") from exc
    if not isinstance(data, dict):
        raise ValueError("CONFIG must be a JSON object")

    collections = data.get("collections")
    if not isinstance(collections, list) or not collections:
        raise ValueError("CONFIG.collections must be a non-empty list of collections")

    parsed: list[CollectionSync] = []
    seen: set[str] = set()
    for item in collections:
        if not isinstance(item, dict):
            raise ValueError(
                "CONFIG.collections entries must be objects with name and cursor"
            )
        raw_name = item.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise ValueError("CONFIG.collections name must be a non-empty string")
        name = raw_name.strip()
        if name in seen:
            raise ValueError(f"CONFIG lists collection {name!r} more than once")
        seen.add(name)
        omit_fields = _omit_field_names(
            item.get("omit"),
            source=f"CONFIG.collections[{name}].omit",
        )
        primary_keys = _primary_key_names(
            item.get("primary_keys"),
            source=f"CONFIG.collections[{name}].primary_keys",
        )
        dropped = _omit_drops_primary_key(omit_fields, primary_keys)
        if dropped is not None:
            raise ValueError(
                f"CONFIG.collections[{name}].omit cannot drop primary key "
                f"via {dropped!r}"
            )
        parsed.append(
            CollectionSync(
                name=name,
                cursor_fields=_cursor_field_names(
                    item.get("cursor"),
                    source=f"CONFIG.collections[{name}].cursor",
                ),
                omit_fields=omit_fields,
                primary_keys=primary_keys,
            )
        )
    return SyncConfig(collections=parsed)


def _collections_to_load(
    database: Any,
    mongo_database: str,
    requested: list[str],
) -> list[str]:
    """Return requested user collections in config order."""
    available = set(_user_collection_names(database))
    missing = [name for name in requested if name not in available]
    if missing:
        listed = ", ".join(missing)
        raise ValueError(
            f"Collections not found or not loadable in {mongo_database}: {listed}"
        )
    return list(requested)


CURSOR_FILE = "mongo_cursors.json"
DEFAULT_BATCH_SIZE = 500


@dataclass(frozen=True)
class _Cursor:
    """Cursor fields and their values on the last document of a page."""

    fields: tuple[str, ...]
    values: tuple[Any, ...]


@dataclass(frozen=True)
class MongoLoadResult:
    """Documents loaded in this call, and whether a backlog remains."""

    more: bool
    documents: dict[str, int]


def _batch_size(override: int | None) -> int:
    if override is not None:
        size = override
    else:
        raw = os.environ.get("BATCH_SIZE", "").strip()
        if not raw:
            return DEFAULT_BATCH_SIZE
        try:
            size = int(raw)
        except ValueError as exc:
            raise ValueError("BATCH_SIZE must be a positive integer") from exc
    if size < 1:
        raise ValueError("batch_size must be a positive integer")
    return size


def _cursor_sort(cursor_fields: list[str]) -> list[tuple[str, int]]:
    return [(field, 1) for field in cursor_fields]


def _cursor_path(pipelines_dir: str) -> Path:
    return Path(pipelines_dir) / CURSOR_FILE


def _doc_id_from_json(value: str) -> Any:
    if len(value) == 24 and all(c in "0123456789abcdefABCDEF" for c in value):
        return ObjectId(value)
    return value


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _lookup_field(doc: dict[str, Any], field: str) -> Any:
    current: Any = doc
    for part in field.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _cursor_value(doc: dict[str, Any], field: str) -> Any:
    value = _lookup_field(doc, field)
    doc_id = doc.get("_id")
    if value is None:
        raise RuntimeError(
            f"Document {doc_id!r} is missing cursor field {field!r}; "
            "cannot advance the page cursor"
        )
    if isinstance(value, datetime):
        return _as_utc(value)
    if isinstance(value, ObjectId):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return value
    if isinstance(value, str):
        return value
    raise RuntimeError(
        f"Document {doc_id!r} cursor field {field!r} has unsupported type "
        f"{type(value).__name__}; cannot advance the page cursor"
    )


def _value_to_json(value: Any) -> dict[str, Any]:
    if isinstance(value, datetime):
        return {"type": "datetime", "value": _as_utc(value).isoformat()}
    if isinstance(value, ObjectId):
        return {"type": "objectId", "value": str(value)}
    if isinstance(value, bool):
        return {"type": "bool", "value": value}
    if isinstance(value, int):
        return {"type": "int", "value": value}
    if isinstance(value, float):
        return {"type": "float", "value": value}
    if isinstance(value, str):
        return {"type": "string", "value": value}
    raise TypeError(f"Cannot store cursor value of type {type(value).__name__}")


def _value_from_json(item: Any, name: str, path: Path) -> Any:
    if not isinstance(item, dict):
        raise ValueError(f"{path} cursor for {name!r} has an invalid value")
    kind = item.get("type")
    value = item.get("value")
    if kind == "datetime" and isinstance(value, str):
        return _parse_iso(value)
    if kind == "objectId" and isinstance(value, str) and value:
        try:
            return ObjectId(value)
        except Exception as exc:
            raise ValueError(
                f"{path} cursor for {name!r} has an invalid ObjectId"
            ) from exc
    if kind == "bool" and isinstance(value, bool):
        return value
    if kind == "int" and isinstance(value, int) and not isinstance(value, bool):
        return value
    if (
        kind == "float"
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
    ):
        return float(value)
    if kind == "string" and isinstance(value, str):
        return value
    raise ValueError(f"{path} cursor for {name!r} has an invalid value")


def _cursor_from_saved(
    name: str,
    raw: Any,
    expected_fields: list[str] | None,
    path: Path,
) -> _Cursor:
    if not isinstance(raw, dict):
        raise ValueError(f"{path} has an invalid cursor for {name!r}")
    if "fields" in raw or "values" in raw:
        saved_fields = _cursor_field_names(
            raw.get("fields"),
            source=f"{path} cursor for {name!r}",
        )
        if expected_fields is not None and saved_fields != expected_fields:
            raise ValueError(
                f"{path} cursor for {name!r} was saved with fields {saved_fields}, "
                f"config cursor is {expected_fields}"
            )
        saved_values = raw.get("values")
        if not isinstance(saved_values, list) or len(saved_values) != len(saved_fields):
            raise ValueError(f"{path} cursor for {name!r} has an invalid value")
        return _Cursor(
            fields=tuple(saved_fields),
            values=tuple(_value_from_json(item, name, path) for item in saved_values),
        )
    if set(raw) == {"updatedAt", "_id"}:
        updated = raw.get("updatedAt")
        doc_id = raw.get("_id")
        if not isinstance(updated, str) or not isinstance(doc_id, str) or not doc_id:
            raise ValueError(f"{path} cursor for {name!r} needs updatedAt and _id")
        legacy = ["updatedAt", "_id"]
        if expected_fields is not None and expected_fields != legacy:
            raise ValueError(
                f"{path} cursor for {name!r} was saved with fields {legacy}, "
                f"config cursor is {expected_fields}"
            )
        return _Cursor(
            fields=tuple(legacy),
            values=(_parse_iso(updated), _doc_id_from_json(doc_id)),
        )
    if expected_fields is None:
        raise ValueError(f"{path} has an invalid cursor for {name!r}")
    raise ValueError(
        f"{path} cursor for {name!r} does not match cursor fields {expected_fields}"
    )


def _load_cursors(
    pipelines_dir: str,
    cursor_fields_by_collection: dict[str, list[str]],
) -> dict[str, _Cursor]:
    path = _cursor_path(pipelines_dir)
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path} must be a JSON object")
    cursors: dict[str, _Cursor] = {}
    for name, raw in data.items():
        if not isinstance(name, str):
            raise ValueError(f"{path} has an invalid cursor for {name!r}")
        cursors[name] = _cursor_from_saved(
            name,
            raw,
            cursor_fields_by_collection.get(name),
            path,
        )
    return cursors


def _save_cursors(pipelines_dir: str, cursors: dict[str, _Cursor]) -> None:
    payload = {
        name: {
            "fields": list(cursor.fields),
            "values": [_value_to_json(value) for value in cursor.values],
        }
        for name, cursor in cursors.items()
    }
    _cursor_path(pipelines_dir).write_text(
        json.dumps(payload, indent=2) + "\n",
        encoding="utf-8",
    )


def _page_query(cursor_fields: list[str], cursor: _Cursor | None) -> dict[str, Any]:
    """Next page after ``cursor``, ordered by ``cursor_fields`` ascending."""
    if cursor is None:
        return {}
    clauses: list[dict[str, Any]] = []
    for index, field in enumerate(cursor_fields):
        clause: dict[str, Any] = {}
        for earlier in range(index):
            clause[cursor_fields[earlier]] = cursor.values[earlier]
        clause[field] = {"$gt": cursor.values[index]}
        clauses.append(clause)
    if len(clauses) == 1:
        return clauses[0]
    return {"$or": clauses}


def _cursor_from_doc(doc: dict[str, Any], cursor_fields: list[str]) -> _Cursor:
    return _Cursor(
        fields=tuple(cursor_fields),
        values=tuple(_cursor_value(doc, field) for field in cursor_fields),
    )


def _read_page(
    coll: Any,
    cursor_fields: list[str],
    cursor: _Cursor | None,
    batch_size: int,
) -> tuple[list[dict[str, Any]], _Cursor | None, bool]:
    query = _page_query(cursor_fields, cursor)
    sort = _cursor_sort(cursor_fields)
    mongo_cursor = coll.find(query).sort(sort).hint(sort).limit(batch_size)
    try:
        docs = list(mongo_cursor)
    finally:
        mongo_cursor.close()
    if not docs:
        return [], None, False
    rows = [_normalize_doc(doc) for doc in docs]
    return rows, _cursor_from_doc(docs[-1], cursor_fields), len(docs) == batch_size


def _require_primary_keys(
    doc: dict[str, Any],
    primary_keys: list[str],
    collection_name: str,
) -> None:
    for field in primary_keys:
        if _lookup_field(doc, field) is None:
            raise RuntimeError(
                f"{collection_name} document {doc.get('_id')!r} is missing "
                f"primary key field {field!r}"
            )


def _page_resource(
    collection_name: str,
    rows: list[dict[str, Any]],
    primary_keys: list[str],
) -> Any:
    table_name = collection_name.lower()

    @dlt.resource(
        name=table_name,
        write_disposition="merge",
        primary_key=primary_keys,
        max_table_nesting=0,
    )
    def collection_rows() -> Iterator[dict[str, Any]]:
        yield from rows

    return collection_rows()


def _collection_specs(collections: list[CollectionSync]) -> list[CollectionSync]:
    if not collections:
        raise ValueError("collections must be a non-empty list")
    specs: list[CollectionSync] = []
    seen: set[str] = set()
    for spec in collections:
        if not isinstance(spec, CollectionSync):
            raise ValueError("collections must be CollectionSync values")
        name = spec.name.strip()
        if not name:
            raise ValueError("collection name must be a non-empty string")
        if name in seen:
            raise ValueError(f"collection {name!r} is listed more than once")
        seen.add(name)
        omit_fields = _omit_field_names(
            spec.omit_fields,
            source=f"{name} omit",
        )
        primary_keys = _primary_key_names(
            spec.primary_keys,
            source=f"{name} primary_keys",
        )
        dropped = _omit_drops_primary_key(omit_fields, primary_keys)
        if dropped is not None:
            raise ValueError(f"{name} omit cannot drop primary key via {dropped!r}")
        specs.append(
            CollectionSync(
                name=name,
                cursor_fields=_cursor_field_names(
                    spec.cursor_fields,
                    source=f"{name} cursor",
                ),
                omit_fields=omit_fields,
                primary_keys=primary_keys,
            )
        )
    return specs


def run_mongo_to_snowflake(
    *,
    mongo_uri: str,
    mongo_database: str,
    collections: list[CollectionSync],
    snowflake_creds: dict[str, str],
    snowflake_dataset: str,
    pipelines_dir: str,
    pipeline_name: str = "mongo_elt",
    batch_size: int | None = None,
    on_batch_committed: Callable[[], None] | None = None,
    should_continue: Callable[[], bool] | None = None,
) -> MongoLoadResult:
    """Load one page per collection, ordered by that collection's cursor."""
    specs = _collection_specs(collections)
    cursor_fields_by_collection = {spec.name: spec.cursor_fields for spec in specs}
    omit_fields_by_collection = {spec.name: spec.omit_fields for spec in specs}
    primary_keys_by_collection = {spec.name: spec.primary_keys for spec in specs}

    page_size = _batch_size(batch_size)
    continue_loading = should_continue or (lambda: True)
    os.makedirs(pipelines_dir, exist_ok=True)

    client: MongoClient = MongoClient(mongo_uri)
    try:
        names = _collections_to_load(
            client[mongo_database],
            mongo_database,
            [spec.name for spec in specs],
        )

        tables: dict[str, str] = {}
        for name in names:
            table = name.lower()
            previous = tables.get(table)
            if previous is not None:
                raise ValueError(
                    f"Collections {previous!r} and {name!r} both map to "
                    f"Snowflake table {table!r}"
                )
            tables[table] = name

        cursors = _load_cursors(pipelines_dir, cursor_fields_by_collection)
        pipeline = dlt.pipeline(
            pipeline_name=pipeline_name,
            pipelines_dir=pipelines_dir,
            destination=snowflake_destination(
                credentials={
                    "host": snowflake_creds["host"],
                    "username": snowflake_creds["username"],
                    "password": snowflake_creds["password"],
                    "database": snowflake_creds["database"],
                    "warehouse": snowflake_creds["warehouse"],
                    "role": snowflake_creds["role"],
                },
            ),
            dataset_name=snowflake_dataset,
        )

        more = False
        documents: dict[str, int] = {}
        for name in names:
            if not continue_loading():
                log.info(
                    "Deferring %s.%s until the next run",
                    mongo_database,
                    name,
                    extra={
                        "event": "collection_deferred",
                        "database": mongo_database,
                        "collection": name,
                    },
                )
                return MongoLoadResult(more=True, documents=documents)

            cursor = cursors.get(name)
            fields = cursor_fields_by_collection[name]
            rows, new_cursor, full = _read_page(
                client[mongo_database][name],
                fields,
                cursor,
                page_size,
            )
            rows = [_omit_fields(row, omit_fields_by_collection[name]) for row in rows]
            for row in rows:
                _require_primary_keys(row, primary_keys_by_collection[name], name)
            documents[name] = len(rows)
            log.info(
                "Page %s.%s: %s documents (batch %s, more=%s)",
                mongo_database,
                name,
                len(rows),
                page_size,
                full,
                extra={
                    "event": "collection_page_loaded",
                    "database": mongo_database,
                    "collection": name,
                    "documents": len(rows),
                    "batch_size": page_size,
                    "more": full,
                },
            )
            if rows:
                info = pipeline.run(
                    [_page_resource(name, rows, primary_keys_by_collection[name])]
                )
                log.info(
                    "dlt load %s: %s",
                    name,
                    info,
                    extra={
                        "event": "dlt_load_completed",
                        "collection": name,
                    },
                )
            if new_cursor is not None:
                cursors[name] = new_cursor
                _save_cursors(pipelines_dir, cursors)
            if on_batch_committed is not None:
                on_batch_committed()
            if full:
                more = True
        return MongoLoadResult(more=more, documents=documents)
    finally:
        client.close()


def snowflake_creds_from_dict(data: dict[str, Any]) -> dict[str, str]:
    """
    Snowflake keys: host, username, password, database, warehouse, role
    (`host` = Snowflake account id, e.g. xy12345.ca-central-1.aws).
    """
    required = ("host", "username", "password", "database", "warehouse", "role")
    for k in required:
        if k not in data or not str(data[k]).strip():
            raise ValueError(f"Snowflake secret missing or empty key: {k}")
    return {k: str(data[k]).strip() for k in required}


def mongo_database_from_uri(mongo_uri: str) -> str:
    if mongo_uri.startswith("mongodb://"):
        rest = mongo_uri[len("mongodb://") :]
    elif mongo_uri.startswith("mongodb+srv://"):
        rest = mongo_uri[len("mongodb+srv://") :]
    else:
        raise ValueError("mongo_url is not a valid MongoDB connection string")

    path = rest.split("?", 1)[0]
    slash = path.find("/")
    if slash < 0 or slash == len(path) - 1:
        raise ValueError("mongo_url must include a database name")
    database = unquote_plus(path[slash + 1 :])
    if not database or "/" in database:
        raise ValueError("mongo_url must include a database name")
    return database


def elt_secret_from_json(raw: str) -> EltSecret:
    """
    Secrets Manager JSON with the Mongo URL and Snowflake credentials:
      {
        "mongo_url": "mongodb://.../database",
        "snowflake": { host, username, password, database, warehouse, role }
      }
    """
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("ELT secret must be a JSON object")

    mongo_url = data.get("mongo_url")
    if not isinstance(mongo_url, str) or not mongo_url.strip():
        raise ValueError("ELT secret missing or empty key: mongo_url")

    snowflake = data.get("snowflake")
    if not isinstance(snowflake, dict):
        raise ValueError("ELT secret missing or invalid key: snowflake")

    return EltSecret(
        mongo_url=mongo_url.strip(),
        snowflake=snowflake_creds_from_dict(snowflake),
    )
