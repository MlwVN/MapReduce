import typer
import requests
from rich import print

import json
from pathlib import Path
#import platformdirs

from . import user, admin

app = typer.Typer(name = "CLI")

UI_BASE = "http://127.0.0.1:9082"

#SESSION_FILE = Path(platformdirs.user_config_dir("mapreducecli", appauthor=False)) / "session.json"
SESSION_FILE = Path("session.json")
SESSION_FILE.parent.mkdir(parents=True, exist_ok=True)

## one of these should be loaded as appropriate only after JWT verification
app.add_typer(user.app, name="user")
app.add_typer(admin.app, name="admin")

@app.command()
def login(
    username: str | None = None,
    password: str | None = None,
):
    if username is None:
        username = typer.prompt("Username")
    if password is None:
        password = typer.prompt("Password", hide_input=True)

    ## you wont believe this but you should actually authenticate here
    try:
        resp = requests.post(f"{UI_BASE}/auth/login", json={"username": username, "password": password})
        resp.raise_for_status()
        SESSION_FILE.write_text(json.dumps(resp.json()))
        print("[green]Logged in via UI service[/green]")
    except requests.RequestException as e:
        typer.echo(f"Cannot reach UI service: {e}")
        raise typer.Exit(code=1)

@app.callback()
## before every function call, check whats going on with the login status
def get_login_status():
    if not SESSION_FILE.exists():
        typer.echo("Not logged in. Redirecting.")
        login()

if __name__ == '__main__':
    app()