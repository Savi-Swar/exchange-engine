# Client pod for the zone-loss run (sdk/python/exchange_sdk/zoneloss.py): the
# Python SDK and the chaos harness's Submitter, nothing else. grpcio and
# protobuf pinned to sdk/python/uv.lock. Build from the repo root:
#   docker build -f k8s/zone-client.Dockerfile -t zone-client:dev .
FROM python:3.12-slim
RUN pip install --no-cache-dir grpcio==1.86.0 protobuf==7.36.2
COPY sdk/python/exchange_sdk /app/exchange_sdk
WORKDIR /app
ENTRYPOINT ["sleep", "infinity"]
