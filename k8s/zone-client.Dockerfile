# Client pod for the zone-loss run (sdk/python/exchange_sdk/zoneloss.py): the
# Python SDK and the chaos harness's Submitter, nothing else. grpcio and
# protobuf pinned to sdk/python/uv.lock. Build from the repo root:
#   docker build -f k8s/zone-client.Dockerfile -t zone-client:dev .
# python:3.12-slim from Google's Docker Hub mirror (the same digest as docker.io), as in
# the main Dockerfile: Hub refused the runners' pulls on 2026-12-16 (429 and 401).
FROM mirror.gcr.io/library/python:3.12-slim
RUN pip install --no-cache-dir grpcio==1.86.0 protobuf==7.36.2
COPY sdk/python/exchange_sdk /app/exchange_sdk
WORKDIR /app
ENTRYPOINT ["sleep", "infinity"]
