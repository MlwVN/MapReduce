import typer
from rich import print

app = typer.Typer()

@app.command()
def list():
    print("[purple]I am an admin[/purple]")