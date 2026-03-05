import typer
from rich import print

import json
from pathlib import Path
import platformdirs

from . import user, admin

app = typer.Typer(name = "test")

SESSION_FILE = Path(platformdirs.user_config_dir("mapreducecli")) / "session.json"


## one of these should be loaded as appropriate only after JWT verification
app.add_typer(user.app, name="user")
app.add_typer(admin.app, name="admin")

@app.command()
def login(
    username: str = typer.Option(..., prompt=True),
    password: str = typer.Option(..., prompt=True, hide_input=True)
):
    ## you wont believe this but you should actually authenticate here
    token = f"token_for_{username}"

    SESSION_FILE.write_text(json.dumps({
        "username": username,
        "token": token
    }))
    print("[green]I will turn you into a compute shader[/green]")

@app.callback()
## before every function call, check whats going on with the JWT
## maybe redirect to login directly if something is wrong?
def get_session():
    if not SESSION_FILE.exists():
        typer.echo("Not logged in. Please run 'login' first.")
        raise typer.Exit()

    return json.loads(SESSION_FILE.read_text())


if __name__ == '__main__':
    app()