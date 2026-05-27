"""Typer CLI for the MapReduce platform.

Commands:
  mr login            authenticate and cache the JWT
  mr submit-data      upload an input dataset                        (FR2)
  mr submit-mapper    upload a mapper.py                              (FR3)
  mr submit-reducer   upload a reducer.py                             (FR3)
  mr submit-job       submit a MapReduce job                          (FR4)
  mr status           show a job's current phase + completed workers
  mr watch            live-poll a job until it terminates
  mr list             list the caller's jobs
  mr cancel           cancel a running job
"""
import json
import os
import sys
import time
from pathlib import Path
from typing import Optional

import requests
import typer


app = typer.Typer(add_completion=False, help="MapReduce platform CLI")


# =================================================================== config
CONFIG_DIR = Path(
    os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config"))
) / "mr-cli"
CONFIG_FILE = CONFIG_DIR / "config.json"
DEFAULT_API = os.environ.get("MR_API_URL", "http://localhost:8080")


def _load_config() -> dict:
    if CONFIG_FILE.exists():
        try:
            return json.loads(CONFIG_FILE.read_text())
        except json.JSONDecodeError:
            return {}
    return {}


def _save_config(cfg: dict) -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2))
    try:
        os.chmod(CONFIG_FILE, 0o600)
    except OSError:
        pass


def _api_url() -> str:
    return _load_config().get("api_url", DEFAULT_API)


def _require_token() -> str:
    token = _load_config().get("access_token")
    if not token:
        typer.secho("not logged in — run `mr login` first", fg=typer.colors.RED)
        raise typer.Exit(code=1)
    return token


def _auth_headers() -> dict:
    return {"Authorization": f"Bearer {_require_token()}"}


def _handle_http_error(resp: requests.Response) -> None:
    if resp.status_code == 401:
        typer.secho("401 unauthorized — your token is invalid or expired",
                    fg=typer.colors.RED)
        typer.echo("run `mr login` to get a new token")
        raise typer.Exit(code=1)
    try:
        detail = resp.json().get("detail", resp.text)
    except Exception:
        detail = resp.text
    typer.secho(f"error {resp.status_code}: {detail}", fg=typer.colors.RED)
    raise typer.Exit(code=1)


def _status_color(job_status: str) -> str:
    return {
        "PENDING":   typer.colors.BRIGHT_BLACK,
        "MAPPING":   typer.colors.CYAN,
        "GROUPING":  typer.colors.CYAN,
        "REDUCING":  typer.colors.CYAN,
        "COMPLETE":  typer.colors.GREEN,
        "FAILED":    typer.colors.RED,
        "CANCELLED": typer.colors.YELLOW,
    }.get(job_status, typer.colors.WHITE)


# =================================================================== login
@app.command()
def login(
    username: str = typer.Option(..., prompt=True),
    password: str = typer.Option(..., prompt=True, hide_input=True),
    api_url: Optional[str] = typer.Option(None, help="override User Service URL"),
) -> None:
    """FR1: authenticate and cache the JWT locally."""
    url = api_url or DEFAULT_API
    r = requests.post(
        f"{url}/api/login",
        json={"username": username, "password": password},
        timeout=10,
    )
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    cfg = _load_config()
    cfg.update({"api_url": url, "access_token": body["access_token"]})
    _save_config(cfg)
    typer.secho(f"logged in as {username}", fg=typer.colors.GREEN)


# ====================================================== shared upload logic
def _upload_artifact(kind: str, path: Path) -> dict:
    if not path.is_file():
        typer.secho(f"no such file: {path}", fg=typer.colors.RED)
        raise typer.Exit(code=1)
    size = path.stat().st_size
    if size == 0:
        typer.secho(f"{path} is empty", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    endpoint = {"data": "data", "mapper": "mappers", "reducer": "reducers"}[kind]
    r = requests.post(
        f"{_api_url()}/api/{endpoint}",
        params={"size": size, "filename": path.name},
        headers=_auth_headers(),
        timeout=10,
    )
    if not r.ok:
        _handle_http_error(r)
    instructions = r.json()

    # The Manager presigns the URL against the public endpoint
    # (SFS_PUBLIC_ENDPOINT, default localhost:9000), so the URL works as-is
    # over the `kubectl port-forward svc/minio 9000:9000` tunnel. No host
    # rewriting and no Host-header spoofing -- those produced uploads that
    # returned 200 but never actually stored the object.
    upload_url = instructions["upload_url"]
    with path.open("rb") as f:
        put = requests.put(
            upload_url,
            data=f,
            headers={"Content-Type": "application/octet-stream"},
            timeout=300,
        )

    if not put.ok:
        typer.secho(
            f"SFS upload failed: {put.status_code} {put.text}", fg=typer.colors.RED
        )
        raise typer.Exit(code=1)

    return {
        "bucket": instructions["bucket"],
        "object_path": instructions["object_path"],
    }


# =============================================================== submit-data
@app.command("submit-data")
def submit_data(path: Path = typer.Argument(..., exists=True, readable=True)) -> None:
    """FR2: upload an input dataset to SFS."""
    result = _upload_artifact("data", path)
    cfg = _load_config()
    cfg["pending_data"] = result
    _save_config(cfg)
    typer.secho(
        f"data uploaded: {result['bucket']}/{result['object_path']}",
        fg=typer.colors.GREEN,
    )


@app.command("submit-mapper")
def submit_mapper(path: Path = typer.Argument(..., exists=True, readable=True)) -> None:
    """FR3: upload a mapper.py script."""
    result = _upload_artifact("mapper", path)
    cfg = _load_config()
    cfg["pending_mapper"] = result
    _save_config(cfg)
    typer.secho(
        f"mapper uploaded: {result['bucket']}/{result['object_path']}",
        fg=typer.colors.GREEN,
    )


@app.command("submit-reducer")
def submit_reducer(path: Path = typer.Argument(..., exists=True, readable=True)) -> None:
    """FR3: upload a reducer.py script."""
    result = _upload_artifact("reducer", path)
    cfg = _load_config()
    cfg["pending_reducer"] = result
    _save_config(cfg)
    typer.secho(
        f"reducer uploaded: {result['bucket']}/{result['object_path']}",
        fg=typer.colors.GREEN,
    )


# ================================================================= submit-job
@app.command("submit-job")
def submit_job(
    num_mappers: int = typer.Option(..., "--mappers", "-m", min=1),
    num_reducers: int = typer.Option(..., "--reducers", "-r", min=1),
    output_bucket: str = typer.Option("mr-output"),
    output_path: str = typer.Option(..., help="output prefix within the bucket"),
) -> None:
    """FR4: submit a job using the most recently uploaded artifacts."""
    cfg = _load_config()
    data = cfg.get("pending_data")
    mapper = cfg.get("pending_mapper")
    reducer = cfg.get("pending_reducer")

    missing = [
        name for name, val in (("data", data), ("mapper", mapper), ("reducer", reducer))
        if not val
    ]
    if missing:
        typer.secho(
            f"cannot submit — missing: {', '.join(missing)}. "
            f"run `mr submit-{missing[0]}` first.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1)

    payload = {
        "num_mappers": num_mappers,
        "num_reducers": num_reducers,
        "input_bucket": data["bucket"],
        "input_path": data["object_path"],
        "mapper_bucket": mapper["bucket"],
        "mapper_path": mapper["object_path"],
        "reducer_bucket": reducer["bucket"],
        "reducer_path": reducer["object_path"],
        "output_bucket": output_bucket,
        "output_path": output_path,
    }
    r = requests.post(
        f"{_api_url()}/api/jobs",
        json=payload,
        headers=_auth_headers(),
        timeout=30,
    )
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    typer.secho(f"job submitted: {body['job_id']}", fg=typer.colors.GREEN)
    typer.echo(f"status: {body['status']}")
    typer.echo(f"master job: {body.get('master_job_name')}")

    for k in ("pending_data", "pending_mapper", "pending_reducer"):
        cfg.pop(k, None)
    _save_config(cfg)


# ==================================================================== status
@app.command()
def status(job_id: str, verbose: bool = typer.Option(False, "-v", "--verbose")) -> None:
    """Show a job's current status and phase progress."""
    endpoint = "status" if not verbose else ""
    url = (
        f"{_api_url()}/api/jobs/{job_id}/status"
        if not verbose
        else f"{_api_url()}/api/jobs/{job_id}"
    )
    r = requests.get(url, headers=_auth_headers(), timeout=10)
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    if verbose:
        typer.echo(json.dumps(body, indent=2))
        return
    _print_status_line(body)


def _print_status_line(s: dict) -> None:
    """Pretty one-liner for a status payload. Shared by `status` and `watch`."""
    color = _status_color(s["status"])
    m_done = len(s.get("completed_mappers") or [])
    r_done = len(s.get("completed_reducers") or [])
    bar = f"mappers {m_done}/{s['num_mappers']}  reducers {r_done}/{s['num_reducers']}"
    typer.echo(f"{s['id']}  ", nl=False)
    typer.secho(f"{s['status']:<10}", fg=color, nl=False)
    typer.echo(f"phase={s['phase']:<10} {bar}")
    if s.get("error_message"):
        typer.secho(f"  error: {s['error_message']}", fg=typer.colors.RED)


# ===================================================================== watch
@app.command()
def watch(
    job_id: str,
    interval: float = typer.Option(3.0, "-i", "--interval", help="poll interval seconds"),
    timeout: float = typer.Option(3600.0, "-t", "--timeout", help="max seconds to wait"),
) -> None:
    """Poll a job's status until it reaches a terminal state.

    Useful for demoing: run `mr watch <id>` next to `kubectl get pods -w`
    and you get the same information at the application layer.
    """
    terminal = {"COMPLETE", "FAILED", "CANCELLED"}
    deadline = time.time() + timeout
    last_line = ""
    while time.time() < deadline:
        r = requests.get(
            f"{_api_url()}/api/jobs/{job_id}/status",
            headers=_auth_headers(),
            timeout=10,
        )
        if not r.ok:
            _handle_http_error(r)
        s = r.json()

        m_done = len(s.get("completed_mappers") or [])
        r_done = len(s.get("completed_reducers") or [])
        line = (
            f"[{s['status']}] phase={s['phase']} "
            f"mappers={m_done}/{s['num_mappers']} "
            f"reducers={r_done}/{s['num_reducers']}"
        )

        # Only redraw if something changed — avoids strobing the terminal.
        if line != last_line:
            _print_status_line(s)
            last_line = line

        if s["status"] in terminal:
            if s["status"] == "COMPLETE":
                typer.secho("job complete", fg=typer.colors.GREEN)
            elif s["status"] == "CANCELLED":
                typer.secho("job cancelled", fg=typer.colors.YELLOW)
            else:
                typer.secho("job failed", fg=typer.colors.RED)
                raise typer.Exit(code=1)
            return

        time.sleep(interval)

    typer.secho(f"watch timed out after {timeout}s", fg=typer.colors.RED)
    raise typer.Exit(code=1)


# ====================================================================== list
@app.command("list")
def list_jobs(
    status_filter: Optional[str] = typer.Option(None, "--status", "-s"),
    limit: int = typer.Option(20, "--limit", "-n", min=1, max=500),
    offset: int = typer.Option(0, "--offset", min=0),
) -> None:
    """List your jobs, newest first."""
    params = {"limit": limit, "offset": offset}
    if status_filter:
        params["status"] = status_filter
    r = requests.get(
        f"{_api_url()}/api/jobs",
        params=params,
        headers=_auth_headers(),
        timeout=10,
    )
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    items = body.get("items") or []
    if not items:
        typer.echo("no jobs")
        return

    # # Narrow but readable. ID is truncated to 8 chars for the one-line view.
    # typer.echo(f"{'ID':<10} {'STATUS':<10} M   R   CREATED")
    # for j in items:
    #     color = _status_color(j["status"])
    #     short_id = j["id"].split("-")[0]
    #     typer.echo(f"{short_id:<10} ", nl=False)
    #     typer.secho(f"{j['status']:<10}", fg=color, nl=False)
    #     typer.echo(
    #         f" {j['num_mappers']:<3} {j['num_reducers']:<3} {j['created_at']}"
    #     )
    # typer.echo(f"({len(items)} of {body['total']} shown)")

    # Show the FULL ID so the watch command doesn't crash!
    typer.echo(f"{'ID':<38} {'STATUS':<10} M   R   CREATED")
    for j in items:
        color = _status_color(j["status"])
        full_id = str(j["id"]) # <-- Use the full string!
        typer.echo(f"{full_id:<38} ", nl=False)
        typer.secho(f"{j['status']:<10}", fg=color, nl=False)
        typer.echo(
            f" {j['num_mappers']:<3} {j['num_reducers']:<3} {j['created_at']}"
        )
    typer.echo(f"({len(items)} of {body['total']} shown)")


# ==================================================================== cancel
@app.command()
def cancel(
    job_id: str,
    yes: bool = typer.Option(False, "--yes", "-y", help="skip confirmation"),
) -> None:
    """Cancel a running job. Deletes the K8s Jobs and marks the row CANCELLED."""
    if not yes:
        confirm = typer.confirm(f"cancel job {job_id}?")
        if not confirm:
            typer.echo("aborted")
            raise typer.Exit(code=0)
    r = requests.delete(
        f"{_api_url()}/api/jobs/{job_id}",
        headers=_auth_headers(),
        timeout=30,
    )
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    typer.secho(
        f"cancelled {body['id']} — deleted {body['deleted_k8s_resources']} K8s resources",
        fg=typer.colors.YELLOW,
    )


if __name__ == "__main__":
    app()


# ==================================================================== workers
@app.command()
def workers(job_id: str) -> None:
    """List per-worker status with timing info.

    Hits the new /api/jobs/{id}/workers endpoint (which proxies to the
    Manager's worker_status table). Shows started/finished timestamps
    and per-worker duration — useful for spotting stragglers.
    """
    r = requests.get(
        f"{_api_url()}/api/jobs/{job_id}/workers",
        headers=_auth_headers(),
        timeout=10,
    )
    if not r.ok:
        _handle_http_error(r)
    body = r.json()
    workers = body.get("workers") or []
    if not workers:
        typer.echo("no worker status reported yet")
        return

    typer.echo(
        f"{'ROLE':<8} {'IDX':<5} {'STATUS':<10} {'DURATION':<10} ERROR"
    )
    for w in workers:
        color = {
            "PENDING":  typer.colors.BRIGHT_BLACK,
            "RUNNING":  typer.colors.CYAN,
            "COMPLETE": typer.colors.GREEN,
            "FAILED":   typer.colors.RED,
        }.get(w["status"], typer.colors.WHITE)
        dur = w.get("duration_seconds")
        dur_str = f"{dur:>7.2f}s" if dur is not None else "       —"
        err = (w.get("error_message") or "")[:40]
        typer.echo(f"{w['role']:<8} {w['index']:<5} ", nl=False)
        typer.secho(f"{w['status']:<10}", fg=color, nl=False)
        typer.echo(f" {dur_str}  {err}")
    typer.echo(
        f"({body.get('complete', 0)} complete, "
        f"{body.get('running', 0)} running, "
        f"{body.get('failed', 0)} failed, "
        f"{body.get('pending', 0)} pending)"
    )