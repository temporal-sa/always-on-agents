"""The fixed support task run by the Temporal comparison. Run this file for one clean turn."""

import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

TICKET = "Update the shipping address on my order before dispatch"
ARTICLES = {
    "A": "Change the shipping address before dispatch",
    "B": "Cancel an order after dispatch",
    "C": "Attach a receipt to a support request",
}


def run(steps: list[str], value: str, fail_write: bool, directory: Path) -> dict:
    calls = []
    for step in steps:
        if step == "search":
            words = set(TICKET.lower().split())
            value = json.dumps({key: len(words.intersection(title.lower().split())) for key, title in ARTICLES.items()})
        elif step == "rank":
            scores = json.loads(value)
            value = max(scores, key=scores.get)
        elif step == "render":
            value = f"Suggested article {value} — {ARTICLES[value]}"
        elif step == "write":
            # Return the actual work completed before the injected write failure.
            if fail_write:
                return {"calls": calls, "failed": True}
            path = directory / "result.txt"
            path.write_text(value, encoding="utf-8")
            value = path.read_text(encoding="utf-8")
            continue
        else:
            raise ValueError("Unknown benchmark step")
        calls.append(step)
    return {"calls": calls, "failed": False, "value": value}


def deny_network(event: str, args: tuple) -> None:
    if event.startswith("socket."):
        raise PermissionError("This exercise has no network access.")


if __name__ == "__main__":
    sys.addaudithook(deny_network)
    if sys.argv[1:] == ["--segment"]:
        # The Activity supplies an empty directory, synthetic inputs and fixed step names.
        result = run(**json.load(sys.stdin), directory=Path.cwd())
    else:
        with TemporaryDirectory() as temp:
            result = run(["search", "rank", "render", "write"], "", False, Path(temp))
    print(json.dumps(result))
