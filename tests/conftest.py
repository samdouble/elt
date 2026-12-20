from __future__ import annotations

import json

import pytest


@pytest.fixture
def snowflake_creds() -> dict[str, str]:
    return {
        "host": "ORGID-ACCTID",
        "username": "elt_user",
        "password": "secret",
        "database": "ELT_DB",
        "warehouse": "COMPUTE_WH",
        "role": "SYSADMIN",
    }


@pytest.fixture
def mongo_url() -> str:
    return "mongodb://localhost:27017/app"


@pytest.fixture
def elt_secret_json(snowflake_creds: dict[str, str], mongo_url: str) -> str:
    return json.dumps(
        {
            "mongo_url": mongo_url,
            "snowflake": snowflake_creds,
        }
    )
