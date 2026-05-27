# Deployment Guide

This project runs on **Kubernetes** (minikube for local development). The
full MapReduce loop — submit → master Job → mapper Jobs → reducer Job →
output in object storage — only works on a cluster, because the Manager
launches workers as real Kubernetes Jobs.

> **Do not use `docker compose` to run this.** The repo contains a
> `docker-compose.yaml`, but starting it alongside the cluster runs a
> *second* MinIO and Postgres that bind the same host ports (notably
> `localhost:9000`). Uploads then silently go to the wrong MinIO while
> the cluster sees empty buckets. Use Kubernetes only. If you ever ran
> `docker compose up`, stop it with `docker compose down` before
> continuing.

---

## 1. Prerequisites

- **minikube** with the Docker driver, and **kubectl**.
- **Docker Desktop** running (minikube's Docker driver needs it).
- **Python 3.11+** on the host, with the CLI dependencies installed
  (`pip install -r requirements.txt`).
- All commands below are **PowerShell** on Windows. On macOS/Linux the
  `kubectl`/`minikube` commands are identical; only the shell-specific
  lines (`Invoke-Expression`, `Invoke-RestMethod`) differ.

---

## 2. Build the four images into minikube

minikube has its own Docker daemon. Point your shell at it, then build —
the images land directly where the cluster can use them, no registry and
no push needed.

```powershell
cd "C:\Users\User\Desktop\DISTRIBUTED SYSTEMS\MapReduce"
minikube start
minikube -p minikube docker-env --shell powershell | Invoke-Expression

docker build -t mr-worker:dev  -f Dockerfile .
docker build -t mr-manager:dev -f services/manager/Dockerfile .
docker build -t mr-auth:dev    -f services/auth/Dockerfile .
docker build -t mr-user:dev    -f services/user/Dockerfile .
```

The manifests reference these tags with `imagePullPolicy: IfNotPresent`,
so the locally built images are used as-is.

> **Rebuilding after a code change:** `docker build` alone is not enough —
> Kubernetes keeps running the old pod. After rebuilding an image you must
> replace its pod, e.g.
> `kubectl -n mapreduce delete pod -l app=manager`.
> Use `docker build --no-cache ...` if a rebuild seems to not pick up your
> changes. The `mr-worker:dev` image is what the **master, mapper, and
> reducer** pods all run — rebuild it after any change under `master/`,
> `workers/`, or `common/`.

---

## 3. Fill in secrets

Edit `k8s/10-secrets.yaml` and set real values for `SFS_ACCESS_KEY`,
`SFS_SECRET_KEY`, `AUTH_JWT_SECRET`, and `POSTGRES_PASSWORD`. The two
`*_DATABASE_URL` values must use the same Postgres user/password. The
defaults in the file (`mr` / `temp_message`, databases `mr` and `auth`)
work for local development as-is.

---

## 4. Apply the manifests in order

```powershell
kubectl apply -f k8s/00-namespace-rbac.yaml
kubectl apply -f k8s/10-secrets.yaml
kubectl apply -f k8s/20-postgres.yaml
kubectl apply -f k8s/21-minio.yaml

# Wait for storage to be Ready before the services start.
kubectl -n mapreduce rollout status deploy/postgres
kubectl -n mapreduce rollout status deploy/minio

kubectl apply -f k8s/30-auth.yaml
kubectl apply -f k8s/31-manager.yaml
kubectl apply -f k8s/32-user.yaml
kubectl apply -f k8s/40-networkpolicy.yaml
```

Confirm everything is up:

```powershell
kubectl get pods -n mapreduce
```

All of `auth`, `user`, `manager`, `minio`, `postgres` should show
`Running`.

---

## 5. Open the access tunnels (each stays open in its own terminal)

The CLI runs on the host and reaches the cluster through tunnels. Each of
the following occupies a terminal and **must stay running** for the whole
session — closing one breaks the corresponding function.

**Terminal A — MinIO** (object storage; required for uploads):
```powershell
kubectl port-forward svc/minio 9000:9000 -n mapreduce
```

**Terminal B — Auth service** (required only for registering users):
```powershell
kubectl port-forward svc/auth 8081:8000 -n mapreduce
```

**Terminal C — User service** (the public API the CLI talks to):
```powershell
minikube service user -n mapreduce --url
```
This prints a URL such as `http://127.0.0.1:XXXXX`. **Leave this terminal
open** — on Windows the minikube tunnel dies when its terminal closes. The
port is random and changes every time you run it; copy the URL for the
login step.

---

## 6. Register a user (only if they are not in the auth DB yet)

Registration goes through the **Auth service** (Terminal B's `8081`
tunnel). There is no `/api/register` on the User service.

```powershell
Invoke-RestMethod -Uri "http://localhost:8081/auth/register" `
  -Method Post `
  -Body (ConvertTo-Json @{username="Captain"; password="123456"}) `
  -ContentType "application/json"
```

To check which users already exist before registering:

```powershell
kubectl -n mapreduce exec deploy/postgres -- psql -U mr -d auth -c "SELECT username FROM users;"
```

(User `mr`, database `auth` — adjust if you changed `k8s/10-secrets.yaml`.)

---

## 7. Run a job — from login to submitted

In a working terminal (not one of the tunnels), using the URL from
Terminal C:

```powershell
cd "C:\Users\User\Desktop\DISTRIBUTED SYSTEMS\MapReduce"

# Log in (enter username + password when prompted):
py cli/mr_cli.py login --api-url "http://127.0.0.1:XXXXX"

# Upload the input data, mapper, and reducer:
py cli/mr_cli.py submit-data data.txt
py cli/mr_cli.py submit-mapper examples/word_count_mapper.py
py cli/mr_cli.py submit-reducer examples/word_count_reducer.py

# Verify the three uploads actually landed in MinIO before submitting:
kubectl -n mapreduce exec deploy/minio -- sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null 2>&1; mc ls -r local/mr-data local/mr-mappers local/mr-reducers"

# Submit the job:
py cli/mr_cli.py submit-job --mappers 2 --reducers 1 --output-path results/word_count
```

> **Re-upload before every submit.** The CLI clears its cached upload
> pointers after a successful `submit-job`, so each new job needs the
> three `submit-*` commands run again. Also, MinIO storage is `emptyDir`
> (see Known Gaps) — if the MinIO pod ever restarts, all uploads are wiped
> and must be re-done. The `mc ls` check above catches an empty bucket
> before you waste a submit.

The `data.txt` input must be **UTF-8 encoded plain text**. A UTF-16 file
(common on Windows from Notepad or `>` redirection) will crash the mapper.
To re-encode if needed:
```powershell
$text = Get-Content data.txt -Raw
[System.IO.File]::WriteAllText("$PWD\data.txt", $text, (New-Object System.Text.UTF8Encoding $false))
```

---

## 8. Watch it execute

`submit-job` prints a job id and a master job name. Use the **label
selector**, not pod names — pod names change when Kubernetes restarts a
pod (e.g. during fault-tolerance recovery).

```powershell
# Master log, live (follows the current master pod by label):
kubectl -n mapreduce logs -f -l mr-role=master --tail=100

# Watch all pods for the run appear and complete:
kubectl get pods -n mapreduce -w

# CLI status / progress:
py cli/mr_cli.py status <job-id>
py cli/mr_cli.py watch  <job-id>
```

A successful run shows the master spawn two mapper pods, then one reducer
pod, all reaching `Completed`, and the master log ending with
`[Master] Job Complete`.

Read the output:

```powershell
kubectl -n mapreduce exec deploy/minio -- sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null 2>&1; mc cat local/mr-output/results/word_count/part-00000.jsonl"
```

---

## 9. Fault tolerance

The Master is the stateful coordinator and is created as a Kubernetes Job
with `restartPolicy=OnFailure` and `backoffLimit=3`, so Kubernetes
restarts the Master pod if it dies. On restart the orchestrator **resumes**
rather than redoing work: it reads the persisted checkpoint
(`GET /manager/jobs/{id}/checkpoint`) and also cross-checks live K8s Job
status, so any worker that already succeeded is not re-run.

To test it — submit a job, wait for the mapping phase to start, then kill
the master:

```powershell
kubectl -n mapreduce delete pod -l mr-role=master --force --grace-period=0
```

Kubernetes recreates it; re-attach to the log and you should see lines
like `resume: mapper indices [...] already complete -- skipping their
launch`, followed by the job completing normally with correct output.

---

## Known gaps / production hardening

Deliberately simple for the student project — call these out in the
write-up so graders know they are understood:

1. **Postgres uses `emptyDir`** — data is lost on pod restart. Use a
   StatefulSet with a PVC, or a managed database.
2. **MinIO is single-node `emptyDir`** — same issue; uploads are lost if
   the MinIO pod restarts. Use the MinIO Operator in distributed mode, or
   a real S3, and point `SFS_ENDPOINT` at it.
3. **Master `backoffLimit=3`** — Kubernetes stops restarting the Master
   after 3 failures. Fine for a demo; raise it in
   `services/manager/k8s_launcher.py` (`build_master_job`) for heavier
   fault-tolerance testing.
4. **No mTLS between services.** Inter-service traffic is plain HTTP. The
   NetworkPolicy blocks cross-namespace access, but anyone inside the
   namespace can reach the services. Add a service mesh or a shared
   bearer-token header.
5. **No rate limiting on `/api/login`** — credentials can be brute-forced.
   Add a rate limiter (ingress annotation, or a token bucket in the User
   Service).
6. **No input size caps on `/api/data`.** The presigned-URL design means
   the User Service never sees the bytes. Enforce a cap in
   `/manager/announce/data` or via MinIO bucket quotas.
7. **Schema creation uses `create_all`.** Real deployments need Alembic
   migrations.
8. **No distributed tracing.** A failure spanning CLI → User → Manager →
   Master → Worker means grepping five sets of logs. Add OpenTelemetry
   with a shared trace id.
9. **CLI uploads via a localhost MinIO port-forward.** The Manager
   presigns upload URLs against `SFS_PUBLIC_ENDPOINT` (default
   `localhost:9000`) so they work over `kubectl port-forward`. A real
   deployment would presign against a publicly reachable S3 endpoint
   instead.