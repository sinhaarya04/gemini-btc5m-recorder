"""Run Fly with its existing saved credential when this shell cannot discover it."""
import json
import os
from pathlib import Path
import subprocess
import sys


def main():
    environment = os.environ.copy()
    if not environment.get("FLY_API_TOKEN"):
        config = Path.home() / ".fly" / "config.yml"
        line = next(
            (line for line in config.read_text().splitlines()
             if line.startswith("access_token:")),
            "",
        )
        raw = line.partition(":")[2].strip()
        if raw.startswith('"'):
            token = json.loads(raw)
        elif raw.startswith("'"):
            token = raw[1:-1].replace("''", "'")
        else:
            token = raw
        if not token or token in ("null", "~"):
            raise SystemExit("No saved Fly credential; run fly auth login.")
        environment["FLY_API_TOKEN"] = token
    # Keep the credential out of command-line arguments, source, and output.
    return subprocess.run(["fly", *sys.argv[1:]], env=environment).returncode


if __name__ == "__main__":
    raise SystemExit(main())
