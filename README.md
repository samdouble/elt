# elt

Loads MongoDB data into Snowflake.

[![CI](https://github.com/samdouble/elt/actions/workflows/checks.yml/badge.svg?branch=master)](https://github.com/samdouble/elt/actions/workflows/checks.yml)
[![Coverage Status](https://coveralls.io/repos/samdouble/elt/badge.svg?branch=master&service=github)](https://coveralls.io/github/samdouble/elt?branch=master)

[![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=fff)](https://www.python.org/)
[![uv](https://img.shields.io/badge/uv-261230.svg?logo=uv&logoColor=#de5fe9)](https://docs.astral.sh/uv/)
[![MongoDB](https://img.shields.io/badge/MongoDB-%234ea94b.svg?logo=mongodb&logoColor=white)](https://www.mongodb.com/)
[![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=fff)](https://www.snowflake.com/)

## Development

```sh
cp env.example .env
uv sync --all-groups
uv run pytest
```
