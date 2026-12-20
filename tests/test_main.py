from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from typing import Any, Literal
from unittest.mock import MagicMock, patch

import pytest

import main as main_mod


def test_iso_utc_naive_assumes_utc() -> None:
    dt = datetime(2024, 6, 1, 12, 30, 0)
    assert main_mod._iso_utc(dt) == "2024-06-01T12:30:00+00:00"


def test_iso_utc_aware() -> None:
    dt = datetime(2024, 6, 1, 12, 30, 0, tzinfo=UTC)
    assert main_mod._iso_utc(dt) == "2024-06-01T12:30:00+00:00"


def test_parse_iso_with_z() -> None:
    assert main_mod._parse_iso("2024-06-01T12:30:00Z") == datetime(
        2024, 6, 1, 12, 30, 0, tzinfo=UTC
    )


def test_parse_iso_with_offset() -> None:
    assert main_mod._parse_iso("2024-06-01T12:30:00+00:00") == datetime(
        2024, 6, 1, 12, 30, 0, tzinfo=UTC
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1", True),
        ("true", True),
        ("YES", True),
        ("on", True),
        ("0", False),
        ("false", False),
        ("", False),
    ],
)
def test_truthy(monkeypatch: pytest.MonkeyPatch, value: str, expected: bool) -> None:
    monkeypatch.setenv("FLAG", value)
    assert main_mod._truthy("FLAG") is expected


def test_truthy_default_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLAG", raising=False)
    assert main_mod._truthy("FLAG") is False
    assert main_mod._truthy("FLAG", default=True) is True


def test_env_required_present(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONGO_URI", "  mongodb://x  ")
    assert main_mod._env_required("MONGO_URI") == "mongodb://x"


def test_env_required_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MONGO_URI", raising=False)
    with pytest.raises(SystemExit) as exc:
        main_mod._env_required("MONGO_URI")
    assert exc.value.code == 2


def test_state_key_sanitizes_slashes() -> None:
    assert (
        main_mod.state_key("mongodb-export", "db/a", "coll/b")
        == "mongodb-export/_state/db_a__coll_b.json"
    )


def test_load_watermark_missing_returns_none() -> None:
    with patch("main.smart_open", side_effect=OSError("missing")):
        assert main_mod.load_watermark("bucket", "key") is None


def test_load_watermark_invalid_json() -> None:
    with patch("main.smart_open", return_value=io.StringIO("not-json")):
        with pytest.raises(SystemExit) as exc:
            main_mod.load_watermark("bucket", "key")
        assert exc.value.code == 2


def test_load_watermark_missing_field() -> None:
    with patch("main.smart_open", return_value=io.StringIO(json.dumps({"x": 1}))):
        with pytest.raises(SystemExit) as exc:
            main_mod.load_watermark("bucket", "key")
        assert exc.value.code == 2


def test_load_watermark_valid() -> None:
    payload = json.dumps({"max_watermark_iso": "2024-06-01T12:00:00Z"})
    with patch("main.smart_open", return_value=io.StringIO(payload)):
        got = main_mod.load_watermark("bucket", "key")
    assert got == datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC)


def test_save_watermark_writes_expected_json() -> None:
    buf = io.StringIO()
    # smart_open used as context manager
    cm = MagicMock()
    cm.__enter__.return_value = buf
    cm.__exit__.return_value = False

    with patch("main.smart_open", return_value=cm):
        main_mod.save_watermark(
            "bucket",
            "state/key.json",
            datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
            "export/key.ndjson.gz",
            3,
        )

    data = json.loads(buf.getvalue())
    assert data["max_watermark_iso"] == "2024-06-01T12:00:00+00:00"
    assert data["last_export_s3_key"] == "export/key.ndjson.gz"
    assert data["last_doc_count"] == 3
    assert "updated_at_iso" in data


def _set_main_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONGO_URI", "mongodb://localhost:27017")
    monkeypatch.setenv("MONGO_DATABASE", "app")
    monkeypatch.setenv("MONGO_COLLECTION", "fights")
    monkeypatch.setenv("S3_BUCKET", "elt-bucket")
    monkeypatch.setenv("S3_PREFIX", "mongodb-export")
    monkeypatch.setenv("WATERMARK_FIELD", "updatedAt")
    monkeypatch.delenv("ALLOW_FULL_SCAN", raising=False)


class _FakeGzip:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.chunks: list[bytes] = []

    def __enter__(self) -> _FakeGzip:
        return self

    def __exit__(self, *args: Any) -> Literal[False]:
        return False

    def write(self, data: bytes) -> None:
        self.chunks.append(data)


def test_main_incremental_query_when_watermark_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_main_env(monkeypatch)
    last = datetime(2024, 1, 1, tzinfo=UTC)
    docs = [
        {
            "_id": "1",
            "updatedAt": datetime(2024, 1, 2, tzinfo=UTC),
            "name": "a",
        }
    ]

    cursor = MagicMock()
    cursor.__iter__.return_value = iter(docs)
    coll = MagicMock()
    coll.find.return_value = cursor
    client = MagicMock()
    client.__getitem__.return_value.__getitem__.return_value = coll

    export_cm = MagicMock()
    export_cm.__enter__.return_value = MagicMock()
    export_cm.__exit__.return_value = False

    state_buf = io.StringIO()
    state_cm = MagicMock()
    state_cm.__enter__.return_value = state_buf
    state_cm.__exit__.return_value = False

    def smart_open_side_effect(uri: str, mode: str = "r", **_kwargs: Any) -> Any:
        if mode == "wb":
            return export_cm
        if mode == "w":
            return state_cm
        # load_watermark path
        raise OSError("no prior state")

    with (
        patch("main.MongoClient", return_value=client),
        patch("main.load_watermark", return_value=last),
        patch("main.smart_open", side_effect=smart_open_side_effect),
        patch("main.gzip.GzipFile", _FakeGzip),
    ):
        main_mod.main()

    coll.find.assert_called_once_with(
        {"updatedAt": {"$gt": last}}, no_cursor_timeout=True
    )
    saved = json.loads(state_buf.getvalue())
    assert saved["last_doc_count"] == 1
    assert saved["max_watermark_iso"] == "2024-01-02T00:00:00+00:00"


def test_main_full_scan_guard_without_watermark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_main_env(monkeypatch)
    with (
        patch("main.MongoClient"),
        patch("main.load_watermark", return_value=None),
    ):
        with pytest.raises(SystemExit) as exc:
            main_mod.main()
        assert exc.value.code == 2


def test_main_zero_docs_leaves_watermark_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_main_env(monkeypatch)
    last = datetime(2024, 1, 1, tzinfo=UTC)

    cursor = MagicMock()
    cursor.__iter__.return_value = iter([])
    coll = MagicMock()
    coll.find.return_value = cursor
    client = MagicMock()
    client.__getitem__.return_value.__getitem__.return_value = coll

    export_cm = MagicMock()
    export_cm.__enter__.return_value = MagicMock()
    export_cm.__exit__.return_value = False

    with (
        patch("main.MongoClient", return_value=client),
        patch("main.load_watermark", return_value=last),
        patch("main.smart_open", return_value=export_cm),
        patch("main.gzip.GzipFile", _FakeGzip),
        patch("main.save_watermark") as save_wm,
    ):
        main_mod.main()

    save_wm.assert_not_called()


def test_main_missing_watermark_field_on_docs_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_main_env(monkeypatch)
    last = datetime(2024, 1, 1, tzinfo=UTC)
    docs = [{"_id": "1", "name": "no-wm"}]

    cursor = MagicMock()
    cursor.__iter__.return_value = iter(docs)
    coll = MagicMock()
    coll.find.return_value = cursor
    client = MagicMock()
    client.__getitem__.return_value.__getitem__.return_value = coll

    export_cm = MagicMock()
    export_cm.__enter__.return_value = MagicMock()
    export_cm.__exit__.return_value = False

    with (
        patch("main.MongoClient", return_value=client),
        patch("main.load_watermark", return_value=last),
        patch("main.smart_open", return_value=export_cm),
        patch("main.gzip.GzipFile", _FakeGzip),
    ):
        with pytest.raises(SystemExit) as exc:
            main_mod.main()
        assert exc.value.code == 2
