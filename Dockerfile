# Single image used by the Master, Mapper, Grouper, and Reducer jobs. The
# entrypoint is selected per-job by overriding `command:` in the K8s Job spec:
#
#   command: ["python", "-m", "master.main"]
#   command: ["python", "-m", "workers.mapper"]
#   command: ["python", "-m", "workers.grouper"]
#   command: ["python", "-m", "workers.reducer"]
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

# Non-root user matching the securityContext in k8s_jobs.py
RUN groupadd -g 1000 mr && useradd -u 1000 -g 1000 -m -s /bin/bash mr

WORKDIR /app

COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY common/  ./common/
COPY master/  ./master/
COPY workers/ ./workers/

RUN chown -R mr:mr /app
USER 1000

# No default CMD — each K8s Job sets its own `command`.
