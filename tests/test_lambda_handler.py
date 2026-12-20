from __future__ import annotations

import json
import logging
import tarfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

import lambda_handler as lh
from mongo_snowflake_pipeline import CollectionSync, MongoLoadResult


def _client_error(code: str) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": "err"}},
        "HeadObject",
    )


def test_handler_requires_sync_config(monkeypatch: pytest.MonkeyPatch) -> None:
    _handler_env(monkeypatch)
    monkeypatch.delenv("CONFIG")
    with pytest.raises(RuntimeError, match="CONFIG"):
        lh.handler({}, None)


def test_handler_rejects_invalid_sync_config(monkeypatch: pytest.MonkeyPatch) -> None:
    _handler_env(monkeypatch)
    monkeypatch.setenv("CONFIG", "{")
    with pytest.raises(ValueError, match="not valid JSON"):
        lh.handler({}, None)


@patch("lambda_handler.boto3.client")
def test_handler_requires_mongo_url(
    mock_boto_client: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    snowflake_creds: dict[str, str],
) -> None:
    _handler_env(monkeypatch)
    sm = MagicMock()
    s3 = MagicMock()
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {
        "SecretString": json.dumps({"snowflake": snowflake_creds})
    }
    with pytest.raises(ValueError, match="mongo_url"):
        lh.handler({}, None)


@patch("lambda_handler.boto3.client")
def test_handler_rejects_mongo_url_without_database(
    mock_boto_client: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    snowflake_creds: dict[str, str],
) -> None:
    _handler_env(monkeypatch)
    sm = MagicMock()
    s3 = MagicMock()
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {
        "SecretString": json.dumps(
            {
                "mongo_url": "  mongodb://localhost:27017  ",
                "snowflake": snowflake_creds,
            }
        )
    }
    with pytest.raises(ValueError, match="database name"):
        lh.handler({}, None)


def test_state_s3_uri_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_BUCKET", "my-bucket")
    monkeypatch.delenv("S3_PREFIX", raising=False)
    bucket, key = lh._state_s3_uri()
    assert bucket == "my-bucket"
    assert key == "mongodb-export/dlt-pipeline-state/dlt_pipeline_state.tar.gz"


def test_state_s3_uri_custom_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_BUCKET", "my-bucket")
    monkeypatch.setenv("S3_PREFIX", "/custom/prefix/")
    bucket, key = lh._state_s3_uri()
    assert bucket == "my-bucket"
    assert key == "custom/prefix/dlt-pipeline-state/dlt_pipeline_state.tar.gz"


def test_download_state_missing_is_noop(tmp_path: Path) -> None:
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    lh._download_state_if_present(s3, "bucket", "key", tmp_path)
    s3.download_file.assert_not_called()


def test_download_state_nosuchkey_is_noop(tmp_path: Path) -> None:
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("NoSuchKey")
    lh._download_state_if_present(s3, "bucket", "key", tmp_path)
    s3.download_file.assert_not_called()


def test_download_state_other_error_raises(tmp_path: Path) -> None:
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("AccessDenied")
    with pytest.raises(ClientError):
        lh._download_state_if_present(s3, "bucket", "key", tmp_path)


def test_download_state_extracts_archive(tmp_path: Path) -> None:
    dest = tmp_path / "dest"
    dest.mkdir()
    archive_src = tmp_path / "payload"
    archive_src.mkdir()
    (archive_src / "mongo_elt").mkdir()
    (archive_src / "mongo_elt" / "state.json").write_text(
        '{"ok": true}\n', encoding="utf-8"
    )

    tar_path = tmp_path / "state.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(archive_src / "mongo_elt", arcname="mongo_elt")

    s3 = MagicMock()

    def fake_download(_bucket: str, _key: str, filename: str) -> None:
        Path(filename).write_bytes(tar_path.read_bytes())

    s3.download_file.side_effect = fake_download

    lh._download_state_if_present(s3, "bucket", "key", dest)
    assert (dest / "mongo_elt" / "state.json").read_text(
        encoding="utf-8"
    ) == '{"ok": true}\n'


def test_download_restores_empty_dlt_package_dirs(tmp_path: Path) -> None:
    dest = tmp_path / "dest"
    dest.mkdir()
    archive_src = tmp_path / "payload" / "mongo_elt" / "load"
    archive_src.mkdir(parents=True)
    (archive_src / ".version").write_text("1.0.2\n", encoding="utf-8")
    (tmp_path / "payload" / "mongo_cursors.json").write_text("{}\n", encoding="utf-8")

    tar_path = tmp_path / "state.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(archive_src / ".version", arcname="mongo_elt/load/.version")
        tf.add(
            tmp_path / "payload" / "mongo_cursors.json",
            arcname="mongo_cursors.json",
        )

    s3 = MagicMock()

    def fake_download(_bucket: str, _key: str, filename: str) -> None:
        Path(filename).write_bytes(tar_path.read_bytes())

    s3.download_file.side_effect = fake_download

    lh._download_state_if_present(s3, "bucket", "key", dest)

    assert (dest / "mongo_elt" / "load" / "normalized").is_dir()
    assert not (dest / "mongo_elt" / "load" / "new").exists()
    assert not (dest / "mongo_elt" / "load" / "loaded").exists()
    assert not (dest / "mongo_elt" / "normalize").exists()
    assert (dest / "mongo_cursors.json").is_file()


def test_upload_state_tars_and_uploads(tmp_path: Path) -> None:
    src = tmp_path / "pipelines"
    pipe = src / "mongo_elt"
    pipe.mkdir(parents=True)
    (pipe / "state.json").write_text('{"v": 1}\n', encoding="utf-8")

    s3 = MagicMock()
    uploaded: dict[str, Any] = {}

    def fake_upload(filename: str, bucket: str, key: str) -> None:
        uploaded["bucket"] = bucket
        uploaded["key"] = key
        uploaded["bytes"] = Path(filename).read_bytes()

    s3.upload_file.side_effect = fake_upload

    lh._upload_state(s3, "bucket", "state/key.tar.gz", src)

    assert uploaded["bucket"] == "bucket"
    assert uploaded["key"] == "state/key.tar.gz"
    extract_dir = tmp_path / "extracted"
    extract_dir.mkdir()
    tar_tmp = tmp_path / "downloaded.tar.gz"
    tar_tmp.write_bytes(uploaded["bytes"])
    with tarfile.open(tar_tmp, "r:gz") as tf:
        tf.extractall(extract_dir, filter="data")
    assert (extract_dir / "mongo_elt" / "state.json").read_text(
        encoding="utf-8"
    ) == '{"v": 1}\n'


def test_upload_state_keeps_empty_package_dirs(tmp_path: Path) -> None:
    src = tmp_path / "pipelines"
    load_dir = src / "mongo_elt" / "load"
    (load_dir / "normalized").mkdir(parents=True)
    (load_dir / ".version").write_text("1.0.2\n", encoding="utf-8")

    s3 = MagicMock()
    uploaded: dict[str, Any] = {}

    def fake_upload(filename: str, _bucket: str, _key: str) -> None:
        uploaded["bytes"] = Path(filename).read_bytes()

    s3.upload_file.side_effect = fake_upload
    lh._upload_state(s3, "bucket", "state/key.tar.gz", src)

    extract_dir = tmp_path / "extracted"
    extract_dir.mkdir()
    tar_tmp = tmp_path / "downloaded.tar.gz"
    tar_tmp.write_bytes(uploaded["bytes"])
    with tarfile.open(tar_tmp, "r:gz") as tf:
        tf.extractall(extract_dir, filter="data")

    assert (extract_dir / "mongo_elt" / "load" / "normalized").is_dir()
    assert (extract_dir / "mongo_elt" / "load" / ".version").read_text(
        encoding="utf-8"
    ) == "1.0.2\n"


def _handler_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRET_ARN", "arn:aws:secretsmanager:us-east-1:1:secret:elt")
    monkeypatch.setenv(
        "CONFIG",
        json.dumps(
            {
                "collections": [
                    {"name": "events", "cursor": ["updatedAt", "_id"]},
                    {"name": "fights", "cursor": ["createdAt", "_id"]},
                ]
            }
        ),
    )
    monkeypatch.setenv("S3_BUCKET", "elt-bucket")
    monkeypatch.setenv("S3_PREFIX", "mongodb-export")
    monkeypatch.setenv("SNOWFLAKE_DATASET", "mongo_raw")


def _patch_pipelines_root(
    monkeypatch: pytest.MonkeyPatch, pipelines_root: Path
) -> None:
    real_path = Path

    def path_factory(*args: Any, **kwargs: Any) -> Path:
        if args and str(args[0]) == "/tmp/dlt-pipelines-root":
            return pipelines_root
        return real_path(*args, **kwargs)

    monkeypatch.setattr(lh, "Path", path_factory)


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_success_uploads_state(
    mock_boto_client: MagicMock,
    mock_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")

    def clients(name: str) -> MagicMock:
        return sm if name == "secretsmanager" else s3

    mock_boto_client.side_effect = clients
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}

    def create_state(*_args: Any, **_kwargs: Any) -> MongoLoadResult:
        pipe = pipelines_root / "mongo_elt"
        pipe.mkdir(parents=True, exist_ok=True)
        (pipe / "state.json").write_text("{}", encoding="utf-8")
        return MongoLoadResult(more=False, documents={"events": 2, "fights": 5})

    mock_run.side_effect = create_state

    result = lh.handler({"source": "aws.events"}, None)

    assert result["statusCode"] == 200
    body = json.loads(result["body"])
    assert body["ok"] is True
    assert body["event"] == "aws.events"
    assert body["collections"] == [
        {"name": "events", "documents": 2},
        {"name": "fights", "documents": 5},
    ]

    mock_run.assert_called_once()
    kwargs = mock_run.call_args.kwargs
    assert kwargs["mongo_uri"] == "mongodb://localhost:27017/app"
    assert kwargs["mongo_database"] == "app"
    assert kwargs["collections"] == [
        CollectionSync("events", ["updatedAt", "_id"]),
        CollectionSync("fights", ["createdAt", "_id"]),
    ]
    assert kwargs["snowflake_dataset"] == "mongo_raw"
    assert kwargs["pipelines_dir"] == str(pipelines_root)
    s3.upload_file.assert_called_once()


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_success_logs_counts(
    mock_boto_client: MagicMock,
    mock_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}

    def create_state(*_args: Any, **_kwargs: Any) -> MongoLoadResult:
        pipe = pipelines_root / "mongo_elt"
        pipe.mkdir(parents=True, exist_ok=True)
        (pipe / "state.json").write_text("{}", encoding="utf-8")
        return MongoLoadResult(more=False, documents={"events": 2, "fights": 5})

    mock_run.side_effect = create_state
    context = MagicMock()
    context.aws_request_id = "req-abc"
    caplog.set_level(logging.INFO)

    lh.handler({"source": "aws.events"}, context)

    completed = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "pipeline_completed"
    ]
    assert len(completed) == 1
    record = completed[0]
    assert getattr(record, "ok") is True
    assert getattr(record, "documents") == 7
    assert getattr(record, "backlog") is False
    assert getattr(record, "collections") == [
        {"name": "events", "documents": 2},
        {"name": "fights", "documents": 5},
    ]


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_pipeline_failure_skips_upload(
    mock_boto_client: MagicMock,
    mock_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}
    mock_run.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        lh.handler({}, None)

    s3.upload_file.assert_not_called()


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_pipeline_failure_logs_error(
    mock_boto_client: MagicMock,
    mock_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}
    mock_run.side_effect = RuntimeError("boom")
    caplog.set_level(logging.INFO)

    with pytest.raises(RuntimeError, match="boom"):
        lh.handler({}, None)

    failed = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "pipeline_failed"
    ]
    assert len(failed) == 1
    assert failed[0].levelno == logging.ERROR
    assert failed[0].exc_info is not None


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_loads_another_page_when_time_remains(
    mock_boto_client: MagicMock,
    mock_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}

    pages = {"n": 0}

    def create_state(*_args: Any, **_kwargs: Any) -> MongoLoadResult:
        pipe = pipelines_root / "mongo_elt"
        pipe.mkdir(parents=True, exist_ok=True)
        (pipe / "state.json").write_text("{}", encoding="utf-8")
        pages["n"] += 1
        if pages["n"] == 1:
            return MongoLoadResult(more=True, documents={"events": 500, "fights": 500})
        return MongoLoadResult(more=False, documents={"events": 10, "fights": 0})

    mock_run.side_effect = create_state
    context = MagicMock()
    context.get_remaining_time_in_millis.return_value = 800_000

    result = lh.handler({}, context)

    assert result["statusCode"] == 200
    assert mock_run.call_count == 2
    body = json.loads(result["body"])
    assert body["collections"] == [
        {"name": "events", "documents": 510},
        {"name": "fights", "documents": 500},
    ]


@patch("lambda_handler.run_mongo_to_snowflake")
@patch("lambda_handler.boto3.client")
def test_handler_leaves_backlog_when_time_is_reserved(
    mock_boto_client: MagicMock,
    mock_mongo_run: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    elt_secret_json: str,
    tmp_path: Path,
) -> None:
    _handler_env(monkeypatch)
    pipelines_root = tmp_path / "dlt-pipelines-root"
    _patch_pipelines_root(monkeypatch, pipelines_root)

    sm = MagicMock()
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404")
    mock_boto_client.side_effect = lambda name: sm if name == "secretsmanager" else s3
    sm.get_secret_value.return_value = {"SecretString": elt_secret_json}

    def create_state(*_args: Any, **_kwargs: Any) -> MongoLoadResult:
        pipe = pipelines_root / "mongo_elt"
        pipe.mkdir(parents=True, exist_ok=True)
        (pipe / "state.json").write_text("{}", encoding="utf-8")
        return MongoLoadResult(more=True, documents={"events": 500})

    mock_mongo_run.side_effect = create_state
    context = MagicMock()
    context.get_remaining_time_in_millis.return_value = 10_000

    result = lh.handler({}, context)

    assert result["statusCode"] == 200
    mock_mongo_run.assert_called_once()
