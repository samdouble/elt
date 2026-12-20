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

## Container image

Tagged releases publish a Lambda-compatible `linux/amd64` image to Docker Hub:

```sh
docker pull samdouble/elt:0.1.0
```

Lambda still runs the image from Amazon ECR in the same region as the function. Copy a published tag into ECR, then point the function at that URI:

```sh
AWS_REGION=us-east-1
ACCOUNT_ID=123456789012
TAG=0.1.0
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

The publish workflow needs GitHub secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_PASSWORD`.
