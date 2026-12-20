# elt

Lambda-compatible Python application to load MongoDB data into Snowflake.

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

## Container image

Tagged releases publish a Lambda-compatible `linux/amd64` image to Docker Hub:

```sh
docker pull samdouble/elt:latest
```

Lambda still runs the image from Amazon ECR in the same region as the function. Copy a published tag into ECR, then point the function at that URI:

```sh
AWS_REGION=us-east-1
ACCOUNT_ID=123456789012
TAG=latest
ECR_URI="${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/elt"

docker pull --platform linux/amd64 "samdouble/elt:${TAG}"
aws ecr get-login-password --region "${AWS_REGION}" \
  | docker login --username AWS --password-stdin "${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"
docker tag "samdouble/elt:${TAG}" "${ECR_URI}:${TAG}"
docker push "${ECR_URI}:${TAG}"
aws lambda update-function-code \
  --region "${AWS_REGION}" \
  --function-name elt \
  --image-uri "${ECR_URI}:${TAG}"
```

## Usage

Each invocation pages MongoDB collections into Snowflake. Documents are merged into tables named after the collection in lowercase. Nested objects stay in a single `VARIANT` column. Pipeline cursors and dlt state are stored in S3 so the next run continues where the last one stopped.

### Invoke

Point the Lambda at `lambda_handler.handler` (the container image already does this). A typical trigger is an EventBridge schedule:

```sh
aws lambda invoke \
  --function-name elt \
  --payload '{"source":"aws.events"}' \
  /tmp/elt-out.json
```

The event is optional. The handler reads `source` for logs and the response body; every other setting comes from the environment and the secret.

Successful runs return:

```json
{
  "statusCode": 200,
  "body": "{\"ok\": true, \"event\": \"aws.events\", \"collections\": [{\"name\": \"events\", \"documents\": 12}]}"
}
```

`documents` is the number of Mongo documents loaded in that invocation. If a backlog remains because the function is close to its timeout, the next invocation continues from the saved cursor.

### Environment variables

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `SECRET_ARN` | yes | | Secrets Manager ARN for the Mongo URL and Snowflake credentials |
| `CONFIG` | yes | | JSON describing which collections to load (see below) |
| `S3_BUCKET` | yes | | Bucket that stores pipeline state |
| `S3_PREFIX` | no | `mongodb-export` | Key prefix for the state archive |
| `SNOWFLAKE_DATASET` | no | `mongo_raw` | Snowflake schema that receives the tables |
| `BATCH_SIZE` | no | `500` | Documents read per collection per page |
| `BATCH_RESERVE_MS` | no | `180000` | Milliseconds of Lambda time kept in reserve so the run can upload state |

State is written to `s3://$S3_BUCKET/$S3_PREFIX/dlt-pipeline-state/dlt_pipeline_state.tar.gz`.

The execution role needs `secretsmanager:GetSecretValue` on the secret, plus `s3:GetObject`, `s3:PutObject`, and `s3:HeadObject` on that key. The function also needs network access to MongoDB and Snowflake. Set the Lambda timeout above `BATCH_RESERVE_MS` so at least one page can finish.

### Secret

`SECRET_ARN` must point at a JSON secret:

```json
{
  "mongo_url": "mongodb+srv://XXX.mongodb.net/db",
  "snowflake": {
    "host": "ORGID-ACCTID",
    "username": "ELT_USER",
    "password": "...",
    "database": "ELT_DB",
    "warehouse": "COMPUTE_WH",
    "role": "SYSADMIN"
  }
}
```

`mongo_url` must include the database name. `host` is the Snowflake account identifier.

### `CONFIG`

`CONFIG` is a JSON object with a non-empty `collections` list. Collections are loaded in that order:

```json
{
  "collections": [
    {"name": "events", "cursor": ["updatedAt", "_id"]},
    {"name": "logins", "cursor": ["createdAt", "_id"]},
    {
      "name": "users",
      "cursor": ["updatedAt", "_id"],
      "omit": ["loginOtpHash", "password", "apiKeys.key"],
      "primary_keys": ["_id"]
    }
  ]
}
```

Each collection accepts:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `name` | yes | | MongoDB collection name. Views and `system.*` collections are rejected |
| `cursor` | yes | | Ordered fields used to page the collection, ascending |
| `omit` | no | none | Fields dropped before the document is written. A dotted name such as `apiKeys.key` also drops that path inside arrays |
| `primary_keys` | no | `["_id"]` | Columns dlt merges on |

`cursor` fields may be nested (`meta.updatedAt`). Supported value types are datetime, ObjectId, boolean, integer, float, and string. Every loaded document must contain each cursor field and each primary key. Create an ascending MongoDB index on the cursor fields, in the same order.

Include a field that changes on update, such as `updatedAt`, when you want later edits to be loaded again. A cursor of `["_id"]` only picks up documents that sort after the last saved id.

`omit` cannot drop a primary key, including a nested key such as `meta.id` when `omit` lists `meta`.

Two collection names that differ only by case map to the same Snowflake table and are rejected.

