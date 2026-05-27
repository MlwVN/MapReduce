# Manager Service image.
#
# Shares the worker image's base (python:3.11-slim + non-root uid 1000) so
# a single kaniko / buildkit cache can serve all four images.
FROM python:3.11-slim

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

RUN groupadd -g 1000 mr && useradd -u 1000 -g 1000 -m -s /bin/bash mr

WORKDIR /app

# Install only what the Manager actually needs — keeps the image small and
# the attack surface tight.
RUN pip install \
    "fastapi>=0.110.0" \
    "uvicorn[standard]>=0.27.0" \
    "pydantic>=2.5.0" \
    "sqlalchemy>=2.0.0" \
    "psycopg2-binary>=2.9.0" \
    "minio>=7.2.0" \
    "kubernetes>=29.0.0"


# Copy the common library
COPY common/ ./common/
# Manager needs its own package plus the empty `services` parent.
COPY services/__init__.py         ./services/
COPY services/manager/            ./services/manager/

RUN chown -R mr:mr /app


# ----------------------------------------------------------
#RUN mkdir -p /root/.kube && \
    #ln -s /var/run/secrets/kubernetes.io/serviceaccount/token /root/.kube/config
# -----------------------------------------------------------


USER 1000



EXPOSE 8000
#------------
#ENV KUBECONFIG=""
#------------

CMD ["uvicorn", "services.manager.main:app", "--host", "0.0.0.0", "--port", "8000"]
