"""Run only the bundled, synthetic support exercise. No customer or generated code enters the runner."""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import temporalio
from temporalio import activity
from temporalio.client import Client
from temporalio.exceptions import ApplicationError, ApplicationErrorCategory

from ..agent.assistant_state import task_key
from ..config import Settings
from ..sa import benchmark
from ..store import AppStore
from .assistant_research import save_research_files


class SAResearchActivities:
    def __init__(self, store: AppStore, client: Client, settings: Settings) -> None:
        self.store, self.client, self.settings = store, client, settings

    def registered(self) -> list:
        return [self.measure_segment, self.archive_comparison]

    @activity.defn
    def measure_segment(self, steps: list[str], value: str, inject: bool) -> dict:
        """Record completed tool calls before inducing one real Activity retry."""
        info = activity.info()
        prior = list(info.heartbeat_details)
        if info.attempt > 1 and (not inject or not prior):
            raise ApplicationError("Unexpected interruption. Discard this measurement.", non_retryable=True)

        # No shell, inherited credentials, arbitrary source, network client or durable output.
        # This limited process runs a trusted fixture. It cannot safely run untrusted code.
        inputs = {"steps": steps, "value": value, "fail_write": inject and info.attempt == 1}
        with TemporaryDirectory() as folder:
            completed = subprocess.run(
                [sys.executable, "-I", "-S", "-B", benchmark.__file__, "--segment"],
                cwd=folder,
                env={},
                input=json.dumps(inputs),
                capture_output=True,
                text=True,
                check=True,
                timeout=5,
            )
        measured = json.loads(completed.stdout)
        if measured["failed"]:
            # Even the inner loop's write-only Activity records an empty trace.
            activity.heartbeat(measured["calls"])
            raise ApplicationError(
                "Intentional failure before the local write.",
                type="BenchmarkWriteFailure",
                category=ApplicationErrorCategory.BENIGN,
            )
        return {
            "value": measured["value"],
            "calls": (prior[0] if prior else []) + measured["calls"],
            "attempts": info.attempt,
        }

    @activity.defn
    async def archive_comparison(self, pool_id: str, results: list[dict]) -> dict:
        """Acquire compute only for the archive. The trials have already finished."""
        info = activity.info()
        workspace = "comparison-" + task_key(info.workflow_id, info.workflow_run_id)[:32]
        if len({row["output"] for row in results}) != 1:
            raise ApplicationError("The trial outputs disagree. Investigate before comparing.", non_retryable=True)
        counts = {row["mode"]: row["calls"] for row in results if row["failure"]}
        summary = (
            f"With one late write failure, the full turn ran {counts['turn']} tool calls, "
            f"selective recovery ran {counts['selected']} and the inner loop ran {counts['inner']}. "
            "These are synthetic tool counts. A cost estimate needs customer traffic, retry rates, "
            "model and tool usage, Temporal usage and pricing."
        )
        files = {
            "README.md": _report(summary, results),
            "benchmark.py": Path(benchmark.__file__).read_text(encoding="utf-8"),
            "comparison.json": json.dumps(results, indent=2, sort_keys=True),
            "architecture.mmd": DIAGRAM,
        }
        settings = replace(self.settings, pool_workflow_id=pool_id)
        saved = await save_research_files(self.store, self.client, settings, workspace, files)
        return {"workspace": workspace, "snapshot_id": saved, "files": list(files), "summary": summary}


DIAGRAM = """flowchart LR
    T[Whole turn] --> T1[Search, rank, render, write]
    S[Selected steps] --> S1[Search and rank] --> S2[Render and write]
    I[Inner loop] --> I1[Search] --> I2[Rank] --> I3[Render] --> I4[Write]
    T1 -. retry .-> T1
    S2 -. retry .-> S2
    I4 -. retry .-> I4
"""


def _report(summary: str, results: list[dict]) -> str:
    rows = "\n".join(
        f"| {row['mode']} | {'late failure' if row['failure'] else 'clean'} | {row['calls']} | "
        f"{row['activities']} | {row['attempts']} | {row['elapsed_ms']} |"
        for row in results
    )
    return f"""# How much work repeats when the final write fails?

{summary}

## Method

Each trial searches three help articles for a synthetic shipping question, ranks matches and
renders the winning article. We count those tool calls separately from the temporary file write.
Each box after a mode label in `architecture.mmd` represents one Activity. Each mode runs once
normally and once with a failure immediately before writing. Temporal retries the failed Activity.
The heartbeat records work completed on the failed attempt. See `comparison.json` for each trace.

| Boundary | Trial | Tool calls | Activities scheduled | Attempts | Elapsed ms |
| --- | --- | ---: | ---: | ---: | ---: |
{rows}

All trials produced “{results[0]["output"]}”. Elapsed time includes queueing, process startup
and retry delay. This single run cannot establish a latency distribution or billable usage.

## What to test next

Keep a turn together when preserving the existing agent loop and minimizing integration work
matter most. If search and ranking dominate retry cost, test the selected boundary. Recording
every step requires the framework to expose each operation and schedules more Activities.
Repeat this experiment with approved representative traces before deciding. No customer
inference, production writes or external messages took place.

## Runner limits

The worker runs its own bundled file in an isolated Python process with a five-second limit
per segment, an empty environment and a temporary working directory. A Python audit hook
rejects socket events. This setup is for the fixed example only. Customer code or generated
code would require a separately approved execution environment and resource limits.

## Reproduce

Run `python3 -I -S benchmark.py` for one clean turn. The source needs only the Python standard
library and removes its temporary file on exit. Expect the article shown above.

For all six trials, install Python {sys.version_info.major}.{sys.version_info.minor}, uv and the Temporal CLI.
From the matching always-on-agents checkout run
`uv run --locked pytest -q -s tests/test_sa_research.py::test_retry_comparison`.
The repository lock pins the Temporal Python SDK (this worker used {temporalio.__version__}).
The test starts a temporary Temporal server and stops it at teardown. Compare call counts
and outputs. Timings will differ. No model credentials or cloud resources are needed.
"""
