FROM public.ecr.aws/lambda/python:3.12 AS builder
WORKDIR /build
RUN pip install --no-cache-dir uv
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

FROM public.ecr.aws/lambda/python:3.12
WORKDIR ${LAMBDA_TASK_ROOT}
COPY --from=builder /build/.venv/lib/python3.12/site-packages ${LAMBDA_TASK_ROOT}
COPY src/mongo_snowflake_pipeline.py src/lambda_handler.py src/structured_logging.py ${LAMBDA_TASK_ROOT}/

CMD ["lambda_handler.handler"]
