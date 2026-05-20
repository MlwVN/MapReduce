# Deployment Guide

Two paths: **local dev with docker-compose** (fast, no K8s, can't run actual
MapReduce jobs), and **Kubernetes** (full loop including worker Jobs).

---

## Local dev with docker-compose

You can exercise login, upload, and job submission — job submission will
fail at the K8s Job creation step, which is expected without a cluster.

```bash
# Build and start everything
docker compose up --build

# In another terminal:
export MR_API_URL=http://localhost:8080
bash scripts/smoke-test.sh
```

Exposed ports:

| Port | Service        |
|------|----------------|
| 5432 | Postgres       |
| 9000 | MinIO S3 API   |
| 9001 | MinIO console  |
| 8001 | Auth Service   |
| 8002 | Manager Service|
| 8080 | User Service (public) |

---

## Kubernetes deployment

### 1. Prerequisites

- A cluster with a CNI that enforces NetworkPolicy (Calico, Cilium). Plain
  kind's default CNI does not — if you use kind, install Calico or skip
  the NetworkPolicy manifest.
- A container registry your cluster can pull from. Below assumes you've
  pushed four images under `registry.example.com/mr/`:
  - `mr-worker:dev`  (from the top-level `Dockerfile`)
  - `mr-manager:dev` (from `services/manager/Dockerfile`)
  - `mr-auth:dev`    (from `services/auth/Dockerfile`)
  - `mr-user:dev`    (from `services/user/Dockerfile`)
- `kubectl` pointing at the cluster.

### 2. Build and push images

```bash
docker build -t registry.example.com/mr/mr-worker:dev  -f Dockerfile .
docker build -t registry.example.com/mr/mr-manager:dev -f services/manager/Dockerfile .
docker build -t registry.example.com/mr/mr-auth:dev    -f services/auth/Dockerfile    .
docker build -t registry.example.com/mr/mr-user:dev    -f services/user/Dockerfile    .
docker push registry.example.com/mr/mr-worker:dev
docker push registry.example.com/mr/mr-manager:dev
docker push registry.example.com/mr/mr-auth:dev
docker push registry.example.com/mr/mr-user:dev
```

If you're using kind, `kind load docker-image mr-worker:dev` etc. avoids
the registry round-trip and the `image:` fields in the manifests work
as-is.

### 3. Fill in secrets

Edit `k8s/10-secrets.yaml`: set real values for `SFS_ACCESS_KEY`,
`SFS_SECRET_KEY`, `AUTH_JWT_SECRET`, and `POSTGRES_PASSWORD`. Update the
two DATABASE_URL values to match the password.

**Do not commit the real values.** The file is a template.

### 4. Apply in order

```bash
kubectl apply -f k8s/00-namespace-rbac.yaml
kubectl apply -f k8s/10-secrets.yaml
kubectl apply -f k8s/20-postgres.yaml
kubectl apply -f k8s/21-minio.yaml
# Wait for postgres + minio to be Ready before the services come up.
kubectl -n mapreduce rollout status deploy/postgres
kubectl -n mapreduce rollout status deploy/minio
kubectl apply -f k8s/30-auth.yaml
kubectl apply -f k8s/31-manager.yaml
kubectl apply -f k8s/32-user.yaml
kubectl apply -f k8s/40-networkpolicy.yaml
```

### 5. Access the User Service

If your cluster has an ingress controller and `mr.local` resolves:

```bash
curl http://mr.local/docs
```

Otherwise port-forward:

```bash
kubectl -n mapreduce port-forward svc/user 8080:8000
curl http://localhost:8080/docs
```

### 6. Register a user and run a job

```bash
# Register — dev endpoint on the Auth Service, not exposed via Ingress.
kubectl -n mapreduce port-forward svc/auth 8001:8000 &
curl -X POST http://localhost:8001/auth/register \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"hunter22"}'

# Use the CLI against the User Service.
export MR_API_URL=http://localhost:8080
python -m cli.mr_cli login
python -m cli.mr_cli submit-data    path/to/data.txt
python -m cli.mr_cli submit-mapper  examples/word_count_mapper.py
python -m cli.mr_cli submit-reducer examples/word_count_reducer.py
python -m cli.mr_cli submit-job --mappers 4 --reducers 2 \
    --output-path jobs/wordcount/out
python -m cli.mr_cli status <job-id>
```

### 7. Watch it execute

```bash
# Master job logs
kubectl -n mapreduce logs -l mr-role=master,mr-job-id=<job-id> -f

# A specific mapper's logs
kubectl -n mapreduce logs -l mr-role=mapper,mr-job-id=<job-id>

# See all jobs for this submission
kubectl -n mapreduce get jobs -l mr-job-id=<job-id>
```

---

## Known gaps / production hardening

The following are deliberately simple for the student project. Spell them
out in your final write-up so the graders know you're aware:

1. **Postgres is `emptyDir`** — data is lost on pod restart. Swap for a
   StatefulSet with a PVC, or point `DATABASE_URL` at a managed database.
2. **MinIO is single-node `emptyDir`** — same issue. Use MinIO Operator in
   distributed mode, or point `SFS_ENDPOINT` at a real S3.
3. **No mTLS between services.** `AUTH_SERVICE_URL` and `MANAGER_SERVICE_URL`
   are plain HTTP. The NetworkPolicy prevents cross-namespace access, but
   anyone inside the namespace can still hit these services. Add a service
   mesh (Linkerd, Istio) or at least a shared bearer token header.
4. **No rate limiting on /api/login.** An attacker can brute-force
   credentials. Add a rate limiter (nginx-ingress annotation or a Redis
   bucket in the User Service).
5. **No input size caps on /api/data.** The presigned-URL approach means
   the User Service never sees the bytes, so it can't reject oversized
   uploads. Enforce the cap either in `/manager/announce/data`
   (pre-upload) or via MinIO bucket quotas.
6. **Schema migrations use `create_all`.** Real deployments need Alembic.
7. **No distributed tracing.** When a job fails somewhere between CLI →
   User → Manager → Master → Worker, you're grepping five sets of logs.
   Add OpenTelemetry and a shared trace ID.
