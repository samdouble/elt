FROM public.ecr.aws/lambda/python:3.12 AS newrelic

ARG NEW_RELIC_AGENT_VERSION=14.4.0
ARG NEW_RELIC_LAMBDA_VERSION=1.0.0
ARG NEW_RELIC_EXTENSION_VERSION=2.7.4
ARG NEW_RELIC_WRAPPER_REF=v14.4.0.0_python
ARG TARGETARCH

RUN dnf install -y unzip \
    && pip install --no-cache-dir \
        "newrelic==${NEW_RELIC_AGENT_VERSION}" \
        "newrelic-lambda==${NEW_RELIC_LAMBDA_VERSION}" \
        -t /opt/python/lib/python3.12/site-packages \
    && curl -fsSL "https://raw.githubusercontent.com/newrelic/newrelic-lambda-layers/${NEW_RELIC_WRAPPER_REF}/python/newrelic_lambda_wrapper.py" \
        -o /opt/python/lib/python3.12/site-packages/newrelic_lambda_wrapper.py \
    && case "$TARGETARCH" in \
        arm64) arch=arm64 ;; \
        amd64) arch=x86_64 ;; \
        *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && curl -fsSL "https://github.com/newrelic/newrelic-lambda-extension-rust/releases/download/v${NEW_RELIC_EXTENSION_VERSION}/newrelic-lambda-extension.${arch}.zip" \
        -o /tmp/newrelic-lambda-extension.zip \
    && unzip /tmp/newrelic-lambda-extension.zip -d /opt \
    && chmod 755 /opt/extensions/newrelic-lambda-extension \
    && rm /tmp/newrelic-lambda-extension.zip \
    && dnf clean all

FROM public.ecr.aws/lambda/python:3.12 AS builder
WORKDIR /build
RUN pip install --no-cache-dir uv
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

FROM public.ecr.aws/lambda/python:3.12
COPY --from=newrelic /opt/ /opt/
WORKDIR ${LAMBDA_TASK_ROOT}
COPY --from=builder /build/.venv/lib/python3.12/site-packages ${LAMBDA_TASK_ROOT}
COPY mongo_snowflake_pipeline.py lambda_handler.py ${LAMBDA_TASK_ROOT}/

ENV NEW_RELIC_LAMBDA_HANDLER=lambda_handler.handler
ENV NEW_RELIC_NO_CONFIG_FILE=true
ENV NEW_RELIC_APP_NAME=elt

CMD ["newrelic_lambda_wrapper.handler"]
