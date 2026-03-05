import typer
from rich import print

app = typer.Typer()

@app.command("list")
def list_():
    print("[yellow]I am a user[/yellow]")