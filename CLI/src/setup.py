from setuptools import setup, find_packages

setup(
    name="mycli",
    version="0.1",
    packages=find_packages(),
    install_requires=[
        "typer", 
        "rich"],
    entry_points={
        "console_scripts": [
            "mycli = cli.client:app",
        ],
    },
)

## run "pip install --editable ." to run the cli with more ease, maybe make a bash script for this to be done automatically