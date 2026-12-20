from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from bson import ObjectId

from mongo_snowflake_pipeline import (
    CollectionSync,
    EltSecret,
    SyncConfig,
    _normalize_doc,
    _omit_fields,
    _user_collection_names,
    elt_secret_from_json,
    mongo_database_from_uri,
    run_mongo_to_snowflake,
    snowflake_creds_from_dict,
    sync_config_from_json,
)


def test_omit_fields_drops_configured_paths() -> None:
    doc = {
        "_id": "abc",
        "emailAddress": "a@example.com",
        "loginOtpHash": "hash",
        "password": "secret",
        "phoneNumberVerificationCode": "123456",
        "apiKeys": [
            {"name": "ci", "key": "live-key", "permissions": ["fights.list"]},
            "not-a-key",
        ],
        "updatedAt": "2026-01-01T00:00:00+00:00",
    }
    out = _omit_fields(
        doc,
        [
            "loginOtpHash",
            "password",
            "phoneNumberVerificationCode",
            "apiKeys.key",
        ],
    )
    assert out["emailAddress"] == "a@example.com"
    assert out["updatedAt"] == "2026-01-01T00:00:00+00:00"
    assert "loginOtpHash" not in out
    assert "password" not in out
    assert "phoneNumberVerificationCode" not in out
    assert out["apiKeys"] == [
        {"name": "ci", "permissions": ["fights.list"]},
        "not-a-key",
    ]


def test_omit_fields_with_no_paths_leaves_the_document() -> None:
    doc = {"loginOtpHash": "keep", "apiKeys": [{"key": "keep"}]}
    assert _omit_fields(doc, []) == doc


def test_normalize_doc_objectid_to_str() -> None:
    oid = ObjectId()
    doc = {"_id": oid, "name": "fight"}
    out = _normalize_doc(doc)
    assert out["_id"] == str(oid)
    assert out["name"] == "fight"


def test_normalize_doc_nested_bson_datetime() -> None:
    when = datetime(2024, 1, 15, 12, 0, tzinfo=UTC)
    oid = ObjectId()
    nested = ObjectId()
    doc = {"_id": oid, "updatedAt": when, "ref": {"id": nested}}
    out = _normalize_doc(doc)
    assert out["_id"] == str(oid)
    assert out["updatedAt"] == "2024-01-15T12:00:00+00:00"
    assert out["ref"]["id"] == str(nested)


def test_snowflake_creds_from_dict_happy(snowflake_creds: dict[str, str]) -> None:
    assert snowflake_creds_from_dict(snowflake_creds) == snowflake_creds


def test_snowflake_creds_from_dict_strips_whitespace() -> None:
    raw = {
        "host": "  acct  ",
        "username": " u ",
        "password": " p ",
        "database": " db ",
        "warehouse": " wh ",
        "role": " role ",
    }
    assert snowflake_creds_from_dict(raw) == {
        "host": "acct",
        "username": "u",
        "password": "p",
        "database": "db",
        "warehouse": "wh",
        "role": "role",
    }


@pytest.mark.parametrize(
    "missing", ["host", "username", "password", "database", "warehouse", "role"]
)
def test_snowflake_creds_from_dict_missing_key(
    snowflake_creds: dict[str, str],
    missing: str,
) -> None:
    data = dict(snowflake_creds)
    del data[missing]
    with pytest.raises(ValueError, match=missing):
        snowflake_creds_from_dict(data)


def test_snowflake_creds_from_dict_empty_key(snowflake_creds: dict[str, str]) -> None:
    data = dict(snowflake_creds)
    data["password"] = "   "
    with pytest.raises(ValueError, match="password"):
        snowflake_creds_from_dict(data)


def test_elt_secret_from_json_happy(
    elt_secret_json: str, snowflake_creds: dict[str, str], mongo_url: str
) -> None:
    assert elt_secret_from_json(elt_secret_json) == EltSecret(
        mongo_url=mongo_url,
        snowflake=snowflake_creds,
    )


@pytest.mark.parametrize(
    ("mongo_uri", "database"),
    [
        ("mongodb://localhost:27017/app", "app"),
        ("mongodb://localhost:27017/app?authSource=admin", "app"),
        ("mongodb://user:pass@localhost:27017/analytics", "analytics"),
        ("mongodb+srv://user:pass@cluster.example.net/app", "app"),
        (
            "mongodb+srv://user:pass@cluster.example.net/foo.bar?retryWrites=true",
            "foo.bar",
        ),
    ],
)
def test_mongo_database_from_uri(mongo_uri: str, database: str) -> None:
    assert mongo_database_from_uri(mongo_uri) == database


@pytest.mark.parametrize(
    "mongo_uri",
    [
        "mongodb://localhost:27017",
        "mongodb://localhost:27017/",
        "mongodb://localhost:27017/?replicaSet=rs0",
        "http://localhost:27017/app",
        "not-a-uri",
    ],
)
def test_mongo_database_from_uri_rejects_missing_database(mongo_uri: str) -> None:
    with pytest.raises(ValueError, match="mongo_url"):
        mongo_database_from_uri(mongo_uri)


def test_elt_secret_from_json_bad_json() -> None:
    with pytest.raises(json.JSONDecodeError):
        elt_secret_from_json("not-json")


def test_elt_secret_from_json_not_object() -> None:
    with pytest.raises(ValueError, match="JSON object"):
        elt_secret_from_json(json.dumps(["x"]))


def test_elt_secret_from_json_strips_mongo_url(
    snowflake_creds: dict[str, str],
) -> None:
    raw = json.dumps(
        {
            "mongo_url": "  mongodb://localhost:27017/app  ",
            "snowflake": snowflake_creds,
        }
    )
    assert elt_secret_from_json(raw).mongo_url == "mongodb://localhost:27017/app"


def test_elt_secret_from_json_missing_mongo_url(
    snowflake_creds: dict[str, str],
) -> None:
    raw = json.dumps({"snowflake": snowflake_creds})
    with pytest.raises(ValueError, match="mongo_url"):
        elt_secret_from_json(raw)


def test_elt_secret_from_json_empty_mongo_url(
    snowflake_creds: dict[str, str],
) -> None:
    raw = json.dumps({"mongo_url": "   ", "snowflake": snowflake_creds})
    with pytest.raises(ValueError, match="mongo_url"):
        elt_secret_from_json(raw)


def test_elt_secret_from_json_missing_snowflake(mongo_url: str) -> None:
    with pytest.raises(ValueError, match="snowflake"):
        elt_secret_from_json(json.dumps({"mongo_url": mongo_url}))


def test_elt_secret_from_json_invalid_snowflake(mongo_url: str) -> None:
    raw = json.dumps({"mongo_url": mongo_url, "snowflake": "nope"})
    with pytest.raises(ValueError, match="snowflake"):
        elt_secret_from_json(raw)


def _consume_resources(resources: list[Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for resource in resources:
        gen = resource._pipe.gen
        original = getattr(gen, "__GEN__", gen)
        rows.extend(original())
    return rows


def _collection(docs: list[dict[str, Any]]) -> MagicMock:
    cursor = MagicMock()
    cursor.__iter__.return_value = iter(docs)
    hinted = MagicMock()
    hinted.limit.return_value = cursor
    ordered = MagicMock()
    ordered.hint.return_value = hinted
    found = MagicMock()
    found.sort.return_value = ordered
    coll = MagicMock()
    coll.find.return_value = found
    return coll


def _assert_page_read(
    coll: MagicMock,
    query: dict[str, Any],
    batch_size: int,
    cursor_fields: list[str] | None = None,
) -> None:
    sort = [(field, 1) for field in (cursor_fields or ["updatedAt", "_id"])]
    coll.find.assert_called_once_with(query)
    coll.find.return_value.sort.assert_called_once_with(sort)
    coll.find.return_value.sort.return_value.hint.assert_called_once_with(sort)
    coll.find.return_value.sort.return_value.hint.return_value.limit.assert_called_once_with(
        batch_size
    )


def _specs(*names: str, cursor: list[str] | None = None) -> list[CollectionSync]:
    fields = ["updatedAt", "_id"] if cursor is None else cursor
    return [CollectionSync(name, list(fields)) for name in names]


def test_sync_config_from_json() -> None:
    raw = json.dumps(
        {
            "collections": [
                {"name": " fights ", "cursor": [" updatedAt ", "_id"]},
                {
                    "name": "users",
                    "cursor": ["updatedAt", "_id"],
                    "omit": [" loginOtpHash ", "apiKeys.key"],
                },
                {
                    "name": "NHLGames",
                    "cursor": ["gameDate"],
                    "omit": [],
                    "primary_keys": [" gameId ", "season"],
                },
            ]
        }
    )
    assert sync_config_from_json(raw) == SyncConfig(
        collections=[
            CollectionSync("fights", ["updatedAt", "_id"]),
            CollectionSync(
                "users",
                ["updatedAt", "_id"],
                ["loginOtpHash", "apiKeys.key"],
            ),
            CollectionSync(
                "NHLGames",
                ["gameDate"],
                primary_keys=["gameId", "season"],
            ),
        ]
    )


@pytest.mark.parametrize(
    ("raw", "match"),
    [
        ("not-json", "not valid JSON"),
        (json.dumps(["fights"]), "JSON object"),
        (json.dumps({}), "collections"),
        (json.dumps({"collections": []}), "collections"),
        (json.dumps({"collections": ["fights"]}), "name and cursor"),
        (json.dumps({"collections": [{"cursor": ["_id"]}]}), "name"),
        (json.dumps({"collections": [{"name": " ", "cursor": ["_id"]}]}), "name"),
        (
            json.dumps(
                {
                    "collections": [
                        {"name": "fights", "cursor": ["_id"]},
                        {"name": " fights ", "cursor": ["_id"]},
                    ]
                }
            ),
            "more than once",
        ),
        (json.dumps({"collections": [{"name": "fights"}]}), "cursor"),
        (
            json.dumps({"collections": [{"name": "fights", "cursor": []}]}),
            "cursor",
        ),
        (
            json.dumps({"collections": [{"name": "fights", "cursor": [" "]}]}),
            "field",
        ),
        (
            json.dumps({"collections": [{"name": "fights", "cursor": ["a..b"]}]}),
            "field",
        ),
        (
            json.dumps({"collections": [{"name": "fights", "cursor": [1]}]}),
            "field names",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {"name": "fights", "cursor": ["updatedAt", "updatedAt"]}
                    ]
                }
            ),
            "more than once",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {
                            "name": "users",
                            "cursor": ["_id"],
                            "omit": "loginOtpHash",
                        }
                    ]
                }
            ),
            "omit",
        ),
        (
            json.dumps(
                {"collections": [{"name": "users", "cursor": ["_id"], "omit": [" "]}]}
            ),
            "field",
        ),
        (
            json.dumps(
                {"collections": [{"name": "users", "cursor": ["_id"], "omit": [1]}]}
            ),
            "field names",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {
                            "name": "users",
                            "cursor": ["_id"],
                            "omit": ["loginOtpHash", "loginOtpHash"],
                        }
                    ]
                }
            ),
            "more than once",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {"name": "fights", "cursor": ["_id"], "primary_keys": []}
                    ]
                }
            ),
            "primary_keys",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {
                            "name": "fights",
                            "cursor": ["_id"],
                            "primary_keys": ["_id", "_id"],
                        }
                    ]
                }
            ),
            "more than once",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {"name": "fights", "cursor": ["_id"], "primary_keys": [1]}
                    ]
                }
            ),
            "field names",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {
                            "name": "users",
                            "cursor": ["_id"],
                            "omit": ["_id"],
                        }
                    ]
                }
            ),
            "primary key",
        ),
        (
            json.dumps(
                {
                    "collections": [
                        {
                            "name": "games",
                            "cursor": ["_id"],
                            "omit": ["meta"],
                            "primary_keys": ["meta.id"],
                        }
                    ]
                }
            ),
            "primary key",
        ),
    ],
)
def test_sync_config_from_json_rejects(raw: str, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        sync_config_from_json(raw)


def test_user_collection_names_skips_views_and_system() -> None:
    database = MagicMock()
    database.list_collections.return_value = [
        {"name": "events", "type": "collection"},
        {"name": "fights", "type": "timeseries"},
        {"name": "fight_view", "type": "view"},
        {"name": "system.indexes", "type": "collection"},
        {"name": "", "type": "collection"},
        "not-a-spec",
    ]
    assert _user_collection_names(database) == ["events", "fights"]


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_reads_a_bounded_page(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("BATCH_SIZE", raising=False)
    monkeypatch.delenv("ALLOW_FULL_SCAN", raising=False)

    fight_id = ObjectId()
    event_id = ObjectId()
    when = datetime(2024, 1, 1, tzinfo=UTC)
    fights = _collection([{"_id": fight_id, "name": "a", "updatedAt": when}])
    events = _collection([{"_id": event_id, "title": "card", "updatedAt": when}])
    database = MagicMock()
    database.list_collections.return_value = [
        {"name": "fights", "type": "collection"},
        {"name": "events", "type": "collection"},
        {"name": "users", "type": "collection"},
        {"name": "fight_view", "type": "view"},
        {"name": "system.indexes", "type": "collection"},
    ]
    database.__getitem__.side_effect = {"fights": fights, "events": events}.__getitem__
    mock_mongo_cls.return_value.__getitem__.return_value = database

    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    yielded: list[dict[str, Any]] = []
    names: list[str] = []

    def capture_run(resources: list[Any]) -> str:
        names.extend(resource.name for resource in resources)
        assert all(resource.max_table_nesting == 0 for resource in resources)
        assert all(resource._hints["primary_key"] == ["_id"] for resource in resources)
        yielded.extend(_consume_resources(resources))
        return "ok"

    pipe.run.side_effect = capture_run
    committed: list[int] = []

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("events", "fights"),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        on_batch_committed=lambda: committed.append(1),
    )

    assert loaded.more is False
    assert loaded.documents == {"events": 1, "fights": 1}
    assert names == ["events", "fights"]
    assert committed == [1, 1]
    _assert_page_read(events, {}, 500)
    _assert_page_read(fights, {}, 500)
    assert [row["_id"] for row in yielded] == [str(event_id), str(fight_id)]
    assert yielded[0]["title"] == "card"
    assert yielded[1]["name"] == "a"
    assert yielded[1]["updatedAt"] == "2024-01-01T00:00:00+00:00"
    saved = json.loads((tmp_path / "mongo_cursors.json").read_text(encoding="utf-8"))
    assert saved["events"] == {
        "fields": ["updatedAt", "_id"],
        "values": [
            {"type": "datetime", "value": "2024-01-01T00:00:00+00:00"},
            {"type": "objectId", "value": str(event_id)},
        ],
    }
    assert saved["fights"]["values"][1]["value"] == str(fight_id)
    mock_mongo_cls.return_value.close.assert_called_once()


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_rejects_missing_collection(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    database = MagicMock()
    database.list_collections.return_value = [{"name": "fights", "type": "collection"}]
    mock_mongo_cls.return_value.__getitem__.return_value = database

    with pytest.raises(ValueError, match="app: users"):
        run_mongo_to_snowflake(
            mongo_uri="mongodb://localhost:27017",
            mongo_database="app",
            collections=_specs("fights", "users"),
            snowflake_creds=snowflake_creds,
            snowflake_dataset="mongo_raw",
            pipelines_dir=str(tmp_path),
        )

    mock_pipeline_fn.assert_not_called()
    mock_mongo_cls.return_value.close.assert_called_once()


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_resumes_after_saved_id(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    last_id = ObjectId()
    when = datetime(2024, 6, 1, 12, 30, tzinfo=UTC)
    (tmp_path / "mongo_cursors.json").write_text(
        json.dumps(
            {
                "fights": {
                    "updatedAt": "2024-06-01T12:30:00+00:00",
                    "_id": str(last_id),
                }
            }
        ),
        encoding="utf-8",
    )
    fights = _collection([])
    database = MagicMock()
    database.list_collections.return_value = [{"name": "fights", "type": "collection"}]
    database.__getitem__.return_value = fights
    mock_mongo_cls.return_value.__getitem__.return_value = database
    mock_pipeline_fn.return_value = MagicMock()

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("fights"),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=25,
    )

    assert loaded.more is False
    assert loaded.documents == {"fights": 0}
    _assert_page_read(
        fights,
        {
            "$or": [
                {"updatedAt": {"$gt": when}},
                {"updatedAt": when, "_id": {"$gt": last_id}},
            ]
        },
        25,
    )
    mock_pipeline_fn.return_value.run.assert_not_called()


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_full_page_reports_more(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2026, 12, 14, tzinfo=UTC)
    first_id = ObjectId(b"\x00" * 12)
    second_id = ObjectId(b"\x00" * 11 + b"\x01")
    fights = _collection(
        [
            {"_id": first_id, "updatedAt": when},
            {"_id": second_id, "updatedAt": when},
        ]
    )
    database = MagicMock()
    database.list_collections.return_value = [{"name": "fights", "type": "collection"}]
    database.__getitem__.return_value = fights
    mock_mongo_cls.return_value.__getitem__.return_value = database
    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    pipe.run.side_effect = lambda resources: _consume_resources(resources)

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("fights"),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=2,
    )

    assert loaded.more is True
    assert loaded.documents == {"fights": 2}
    saved = json.loads((tmp_path / "mongo_cursors.json").read_text(encoding="utf-8"))
    assert saved["fights"] == {
        "fields": ["updatedAt", "_id"],
        "values": [
            {"type": "datetime", "value": "2026-12-14T00:00:00+00:00"},
            {"type": "objectId", "value": str(second_id)},
        ],
    }

    hinted = fights.find.return_value.sort.return_value.hint.return_value
    hinted.limit.return_value.__iter__.return_value = iter([])
    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("fights"),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=2,
    )
    assert loaded.more is False
    assert loaded.documents == {"fights": 0}
    assert fights.find.call_args_list[1].args[0] == {
        "$or": [
            {"updatedAt": {"$gt": when}},
            {"updatedAt": when, "_id": {"$gt": second_id}},
        ]
    }


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_defers_when_time_is_reserved(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 1, 1, tzinfo=UTC)
    events = _collection([{"_id": ObjectId(), "updatedAt": when}])
    fights = _collection([{"_id": ObjectId(), "updatedAt": when}])
    database = MagicMock()
    database.list_collections.return_value = [
        {"name": "events", "type": "collection"},
        {"name": "fights", "type": "collection"},
    ]
    database.__getitem__.side_effect = {"events": events, "fights": fights}.__getitem__
    mock_mongo_cls.return_value.__getitem__.return_value = database
    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    pipe.run.side_effect = lambda resources: _consume_resources(resources)
    started = {"ok": True}

    def gate() -> bool:
        allowed = started["ok"]
        started["ok"] = False
        return allowed

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("events", "fights"),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=1,
        should_continue=gate,
    )

    assert loaded.more is True
    assert loaded.documents == {"events": 1}
    events.find.assert_called_once()
    fights.find.assert_not_called()


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_rejects_doc_without_watermark(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    fights = _collection([{"_id": ObjectId(), "name": "a"}])
    database = MagicMock()
    database.list_collections.return_value = [{"name": "fights", "type": "collection"}]
    database.__getitem__.return_value = fights
    mock_mongo_cls.return_value.__getitem__.return_value = database
    mock_pipeline_fn.return_value = MagicMock()

    with pytest.raises(RuntimeError, match="updatedAt"):
        run_mongo_to_snowflake(
            mongo_uri="mongodb://localhost:27017",
            mongo_database="app",
            collections=_specs("fights"),
            snowflake_creds=snowflake_creds,
            snowflake_dataset="mongo_raw",
            pipelines_dir=str(tmp_path),
            batch_size=1,
        )

    assert not (tmp_path / "mongo_cursors.json").exists()


def _database_with(name: str, coll: MagicMock) -> MagicMock:
    database = MagicMock()
    database.list_collections.return_value = [{"name": name, "type": "collection"}]
    database.__getitem__.return_value = coll
    return database


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_resumes_on_configured_cursor_fields(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 6, 1, 12, 30, tzinfo=UTC)
    last_id = ObjectId()
    (tmp_path / "mongo_cursors.json").write_text(
        json.dumps(
            {
                "fights": {
                    "fields": ["updatedAt", "seq", "_id"],
                    "values": [
                        {"type": "datetime", "value": "2024-06-01T12:30:00+00:00"},
                        {"type": "int", "value": 7},
                        {"type": "objectId", "value": str(last_id)},
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    fights = _collection([])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "fights", fights
    )
    mock_pipeline_fn.return_value = MagicMock()

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("fights", cursor=["updatedAt", "seq", "_id"]),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=10,
    )

    assert loaded.documents == {"fights": 0}
    _assert_page_read(
        fights,
        {
            "$or": [
                {"updatedAt": {"$gt": when}},
                {"updatedAt": when, "seq": {"$gt": 7}},
                {"updatedAt": when, "seq": 7, "_id": {"$gt": last_id}},
            ]
        },
        10,
        ["updatedAt", "seq", "_id"],
    )


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_single_cursor_field_omits_or(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 3, 1, tzinfo=UTC)
    (tmp_path / "mongo_cursors.json").write_text(
        json.dumps(
            {
                "games": {
                    "fields": ["meta.updatedAt"],
                    "values": [
                        {"type": "datetime", "value": "2024-03-01T00:00:00+00:00"}
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    games = _collection([])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "games", games
    )
    mock_pipeline_fn.return_value = MagicMock()

    run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("games", cursor=["meta.updatedAt"]),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
    )

    _assert_page_read(
        games,
        {"meta.updatedAt": {"$gt": when}},
        500,
        ["meta.updatedAt"],
    )


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_saves_nested_cursor_field(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 3, 1, tzinfo=UTC)
    game_id = ObjectId()
    games = _collection([{"_id": game_id, "meta": {"updatedAt": when}}])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "games", games
    )
    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    pipe.run.side_effect = lambda resources: _consume_resources(resources)

    run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=_specs("games", cursor=["meta.updatedAt"]),
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=1,
    )

    saved = json.loads((tmp_path / "mongo_cursors.json").read_text(encoding="utf-8"))
    assert saved["games"] == {
        "fields": ["meta.updatedAt"],
        "values": [{"type": "datetime", "value": "2024-03-01T00:00:00+00:00"}],
    }


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_rejects_saved_cursor_for_other_fields(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    (tmp_path / "mongo_cursors.json").write_text(
        json.dumps(
            {
                "fights": {
                    "fields": ["createdAt", "_id"],
                    "values": [
                        {"type": "datetime", "value": "2024-01-01T00:00:00+00:00"},
                        {"type": "objectId", "value": str(ObjectId())},
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    fights = _collection([])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "fights", fights
    )
    mock_pipeline_fn.return_value = MagicMock()

    with pytest.raises(ValueError, match="createdAt"):
        run_mongo_to_snowflake(
            mongo_uri="mongodb://localhost:27017",
            mongo_database="app",
            collections=_specs("fights"),
            snowflake_creds=snowflake_creds,
            snowflake_dataset="mongo_raw",
            pipelines_dir=str(tmp_path),
        )

    fights.find.assert_not_called()


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_rejects_unsupported_cursor_type(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    fights = _collection([{"_id": ObjectId(), "seq": {"n": 1}}])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "fights", fights
    )
    mock_pipeline_fn.return_value = MagicMock()

    with pytest.raises(RuntimeError, match="unsupported type"):
        run_mongo_to_snowflake(
            mongo_uri="mongodb://localhost:27017",
            mongo_database="app",
            collections=_specs("fights", cursor=["seq"]),
            snowflake_creds=snowflake_creds,
            snowflake_dataset="mongo_raw",
            pipelines_dir=str(tmp_path),
            batch_size=1,
        )


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_pages_each_collection_with_its_cursor(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 5, 1, tzinfo=UTC)
    event_id = ObjectId()
    fight_id = ObjectId()
    (tmp_path / "mongo_cursors.json").write_text(
        json.dumps(
            {
                "fighters": {
                    "fields": ["createdAt"],
                    "values": [
                        {"type": "datetime", "value": "2024-01-01T00:00:00+00:00"}
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    events = _collection([{"_id": event_id, "updatedAt": when}])
    fights = _collection([{"_id": fight_id, "seq": 4}])
    database = MagicMock()
    database.list_collections.return_value = [
        {"name": "events", "type": "collection"},
        {"name": "fights", "type": "collection"},
    ]
    database.__getitem__.side_effect = {"events": events, "fights": fights}.__getitem__
    mock_mongo_cls.return_value.__getitem__.return_value = database
    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    pipe.run.side_effect = lambda resources: _consume_resources(resources)

    loaded = run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=[
            CollectionSync("events", ["updatedAt", "_id"]),
            CollectionSync("fights", ["seq"]),
        ],
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=10,
    )

    assert loaded.documents == {"events": 1, "fights": 1}
    _assert_page_read(events, {}, 10, ["updatedAt", "_id"])
    _assert_page_read(fights, {}, 10, ["seq"])
    saved = json.loads((tmp_path / "mongo_cursors.json").read_text(encoding="utf-8"))
    assert saved["events"]["fields"] == ["updatedAt", "_id"]
    assert saved["events"]["values"][1] == {"type": "objectId", "value": str(event_id)}
    assert saved["fights"] == {
        "fields": ["seq"],
        "values": [{"type": "int", "value": 4}],
    }
    assert saved["fighters"]["fields"] == ["createdAt"]


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_omits_fields_from_that_collection(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 5, 1, tzinfo=UTC)
    users = _collection(
        [
            {
                "_id": ObjectId(),
                "updatedAt": when,
                "emailAddress": "a@example.com",
                "loginOtpHash": "hash",
                "apiKeys": [{"name": "ci", "key": "live-key"}],
            }
        ]
    )
    fights = _collection(
        [
            {
                "_id": ObjectId(),
                "updatedAt": when,
                "loginOtpHash": "keep",
            }
        ]
    )
    database = MagicMock()
    database.list_collections.return_value = [
        {"name": "users", "type": "collection"},
        {"name": "fights", "type": "collection"},
    ]
    database.__getitem__.side_effect = {"users": users, "fights": fights}.__getitem__
    mock_mongo_cls.return_value.__getitem__.return_value = database
    loaded_rows: list[dict[str, Any]] = []

    def run(resources: list[Any]) -> None:
        loaded_rows.extend(_consume_resources(resources))

    mock_pipeline_fn.return_value.run.side_effect = run

    run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=[
            CollectionSync(
                "users",
                ["updatedAt", "_id"],
                ["loginOtpHash", "apiKeys.key"],
            ),
            CollectionSync("fights", ["updatedAt", "_id"]),
        ],
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=10,
    )

    users_row, fights_row = loaded_rows
    assert users_row["emailAddress"] == "a@example.com"
    assert "loginOtpHash" not in users_row
    assert users_row["apiKeys"] == [{"name": "ci"}]
    assert fights_row["loginOtpHash"] == "keep"


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_merges_on_configured_primary_keys(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 5, 1, tzinfo=UTC)
    games = _collection(
        [{"_id": ObjectId(), "gameId": 12, "season": 2024, "updatedAt": when}]
    )
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "NHLGames", games
    )
    pipe = MagicMock()
    mock_pipeline_fn.return_value = pipe
    seen_keys: list[list[str]] = []

    def run(resources: list[Any]) -> None:
        seen_keys.extend(resource._hints["primary_key"] for resource in resources)
        _consume_resources(resources)

    pipe.run.side_effect = run

    run_mongo_to_snowflake(
        mongo_uri="mongodb://localhost:27017",
        mongo_database="app",
        collections=[
            CollectionSync(
                "NHLGames",
                ["updatedAt", "_id"],
                primary_keys=["gameId", "season"],
            )
        ],
        snowflake_creds=snowflake_creds,
        snowflake_dataset="mongo_raw",
        pipelines_dir=str(tmp_path),
        batch_size=10,
    )

    assert seen_keys == [["gameId", "season"]]


@patch("mongo_snowflake_pipeline.snowflake_destination")
@patch("mongo_snowflake_pipeline.dlt.pipeline")
@patch("mongo_snowflake_pipeline.MongoClient")
def test_run_mongo_to_snowflake_rejects_doc_without_primary_key(
    mock_mongo_cls: MagicMock,
    mock_pipeline_fn: MagicMock,
    _mock_dest: MagicMock,
    snowflake_creds: dict[str, str],
    tmp_path: Any,
) -> None:
    when = datetime(2024, 5, 1, tzinfo=UTC)
    games = _collection([{"_id": ObjectId(), "updatedAt": when}])
    mock_mongo_cls.return_value.__getitem__.return_value = _database_with(
        "NHLGames", games
    )
    mock_pipeline_fn.return_value = MagicMock()

    with pytest.raises(RuntimeError, match="gameId"):
        run_mongo_to_snowflake(
            mongo_uri="mongodb://localhost:27017",
            mongo_database="app",
            collections=[
                CollectionSync(
                    "NHLGames",
                    ["updatedAt", "_id"],
                    primary_keys=["gameId"],
                )
            ],
            snowflake_creds=snowflake_creds,
            snowflake_dataset="mongo_raw",
            pipelines_dir=str(tmp_path),
            batch_size=10,
        )

    mock_pipeline_fn.return_value.run.assert_not_called()
