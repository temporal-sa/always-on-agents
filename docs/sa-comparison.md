# What repeats after a late write failure?

A support agent searches three help articles, ranks the matches, renders a recommendation and writes it to a temporary file. This exercise runs the same task with three different Temporal Activity boundaries. The customer decision is where to add a recovery point if a late failure repeats expensive work.

## Run the comparison

From the repository root, use Python 3.12 or later, uv and the Temporal CLI. No provider credentials are needed.

```bash
uv run --locked pytest -q -s tests/test_sa_research.py::test_retry_comparison
```

The [test](../tests/test_sa_research.py) starts a temporary Temporal server and runs each design twice. In the second run it interrupts the first attempt just before the write. A heartbeat records which tools finished on that attempt. Temporal retries the failed Activity. The test checks the output of every run, replays the helper history and shuts down the server.

| Design | Activities per run | Clean tool calls | Tool calls with failure | What repeated |
| --- | ---: | ---: | ---: | --- |
| Whole turn | 1 | 3 | 6 | Search, rank, render and the write attempt |
| Selected steps | 2 | 3 | 4 | Render and the write attempt |
| Inner loop | 4 | 3 | 3 | The write attempt alone |

These are measured counts for the [synthetic task](../src/always_on_agents/sa/benchmark.py). The file write is counted separately from the three tools. All six trials selected article A. Each failure added one Activity attempt. The table excludes the separate archive step.

Start with one Activity when the customer wants to keep the existing agent loop intact. If search and ranking are expensive, recording their combined result avoids repeating both at the cost of another Activity per turn. Finer recovery requires exposing more operations. To compare costs, measure representative traffic, failure frequency, model and tool usage, and Temporal usage. Apply the customer's pricing separately. This exercise makes no model calls. Elapsed time includes local process startup, queueing and retry delay.

## Inspect the evidence

The [helper Workflow](../src/always_on_agents/workflows/sa_research.py) runs on the background queue and signals the workload when it finishes. Open **Technical work** for the history link and download the package. It contains the trial traces in `comparison.json`, the boundaries in `architecture.mmd`, a report in `README.md` and the executable `benchmark.py`. From the extracted folder, run one clean turn with the Python standard library.

```bash
python3 -I -S benchmark.py
```

The [runner](../src/always_on_agents/activities/sa_research.py) accepts only fixed steps from the Workflow. It starts a separate Python process with an empty environment, a five-second timeout per segment and a temporary working directory. A Python audit hook rejects socket operations. These limits apply to the bundled trusted fixture. Untrusted or generated code requires a separately approved, isolated environment.

## If archiving fails

The measurements are already in Temporal history. A separate [archive Activity](../src/always_on_agents/activities/assistant_research.py) borrows a workspace from the existing pool, writes the files and snapshots them before release. The test loses the response after the snapshot succeeds. The retry recognizes the saved files and returns the same snapshot ID. The test verifies one snapshot, one released lease and no repeated trials.

If the archive exhausts its retries, inspect the helper's `measurements` Query and Activity history. The workload receives a failure notice. Starting another comparison runs a fresh experiment.
