# AGENTS.md

A Temporal reference implementation (Python 3.12, `temporalio` 1.36.1) of a
personal assistant with account, portfolio and briefing examples. With automatic
selection, one API key selects its provider. Both keys select Claude with an
OpenAI backup. Explicit provider or task settings disable automatic selection.
The worker also supports Bedrock and local Ollama.
[Start here](README.md#what-wakes-a-conversation) for the three layers and
[see the reference](docs/reference.md#article-to-code) for the separate labs.

## Review a change

Trace one event through automations, the agent and compute first. Then review
each changed file from these three perspectives. Record a score out of ten,
one concrete finding and the evidence for it. Repeat after integration.

| Reviewer | What to check |
| --- | --- |
| Maintainer grading simplicity | Can you follow the first turn from intake to receipt and identify the one function to replace with an existing agent? Look for duplicated policy or provider logic. |
| Temporal engineer grading technical depth | Stop a worker or fail a step. Use history and receipts to show which work repeats, which result survives and who can authorize a side effect. Replay the saved histories. |
| First-time OSS user grading ease of use | Start in a clean checkout. Run the recovery test without credentials, launch the assistant with a real model and try the adapter guide. Record every missing step. |

## Check every change

```bash
uv run --locked --extra slack pytest -q
uvx ruff@0.14.5 format --check src tests examples
uvx ruff@0.14.5 check src tests examples
(
  for file in src/always_on_agents/web/static/*.js; do
    node --check "$file" || exit 1
  done
)
```

- **pytest** starts its own Temporal dev server. The full suite takes a few minutes. Run the [quickstart](README.md#quickstart) for a single recovery check.
- **Tests never call a model:** they inject `tests/fake_model.py`, and the
  client tests use mock HTTP transports, so no API key is needed.
- **Replay check:** a test that ends with `assert_replays(handle)` replays the
  history it just produced against the current code.
  - It catches non-determinism.
  - It does not prove that Workflows already running on older code can replay.
    Use `workflow.patched()` for command changes and keep captured histories in
    `tests/histories/` unchanged. Those fixtures check the original session,
    memory, and workspace paths from commit `7c7118c`.

## Rules

- **The app always runs real inference** through `anthropic`, `bedrock`, `openai` or `ollama`.
  - Never add scripted responses or a mock model path under `src/`. Ollama uses installed model weights.
  - Check every selected primary and backup before polling. Keep provider selection inside Activities.
  - Give each model step a stable, distinct `log_key` to scope fallback to the failed call.
  - Keep model doubles in tests. Integration tests pass `tests/fake_model.py` through `build_workers(model=...)`.
- **The conversation format is Claude Messages everywhere**: Workflow state, `ModelRequest`, `ModelResponse`.
  - The [router](src/always_on_agents/routing.py) selects a client. Provider differences stay in `llm.py`, `llm_openai.py` and `llm_ollama.py`.
  - A new provider is a new client with `complete(ModelRequest) -> ModelResponse` that translates at the edge.
  - Never put provider-specific branches in Workflows or the agent loop.
- **Never read, print or commit `.env`.** It holds the API key.
- **Workflow code (`workflows/`) is deterministic.**
  - No I/O.
  - No `datetime.now()`, `random` or `uuid`. Use `workflow.now()`, and build IDs from `workflow.info()`, `tool_use_id` or counters kept in Workflow state.
  - Put side effects in Activities.
  - Update validators only read state; they never change it.
  - Import application modules inside `workflow.unsafe.imports_passed_through()`.
- **Every external effect is keyed by an ID derived from durable data** (turn, tool_use, approval, batch or request ID), and `store.py` deduplicates on that key.
  - A random or time-based key makes a retry repeat the effect.
  - The keys are listed under "Design notes" in `README.md` and `docs/reference.md`.
- **`domain.py` dataclasses are Temporal payloads, serialized to JSON by field name.**
  - Add new fields with defaults.
  - Don't rename or remove fields that running Workflows or Schedules carry.
- **Temporal owns pending work.** Send owner events to the conversation Workflow. Keep goals, rules, timers and unresolved decisions there. The transcript stores completed turns and receipts. Model fallback reads the previous Activity heartbeat.
- **Continue-As-New carries Workflow state in the input** through `Conversation`, `SessionState`, `PoolState` and `ConsolidationInput`.
  - New state that isn't added there is lost at the next Continue-As-New.
  - Call `continue_as_new` only after `workflow.all_handlers_finished`.
- **`AppStore` is blocking SQLite.** Async Activities call it through `asyncio.to_thread`. A direct call blocks the event loop and stalls heartbeats.
- **Retries belong to Temporal.**
  - Every SDK client uses `max_retries=0`.
  - Classify errors in `llm.py` as retryable or non-retryable `ApplicationError` instead of adding retry loops.
- **Register new Activities and Workflows** in `worker.build_workers` / `WORKFLOWS`.
- **Keep the structure flat.** This is a reference implementation meant to be read top to bottom:
  - Extend the existing modules rather than adding layers, base classes or registries.
  - The UI has no build step and no framework.
  - The Portfolio, Briefings, and Memory views stay read-only: the user acts through the assistant.
  - Synthetic holdings and quotes are input fixtures, not a scripted model path.
    Portfolio interpretation always calls the configured model.
  - A finding is not a delivery. Portfolio delivery jobs run independently;
    reports and alerts share the application's actual delivery ledger.

## Comment conventions

- **Docstrings and plain comments are for human readers.** They explain the
  pattern and why it exists. Don't rewrite them as rules.
- **`# agent(<kind>): ...` (`// agent(...)` in JS) marks a rule that an edit
  could break without any test failing nearby:**
  - `invariant`: must stay true, or retries duplicate effects, work is lost, or a Workflow deadlocks.
  - `trade-off`: a deliberate choice. Don't "fix" it unless the reason no longer holds.
  - `constraint`: imposed by Temporal, the Claude API or another file. Changing it needs the matching change named in the note.
- **Keep each note true when you edit the code beside it,** and delete it when the rule no longer applies.
- **Don't add notes that restate what the code does.**
- **Find every note** with `grep -rn "agent(" src tests`.
