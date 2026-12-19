# Reference for the examples and recovery drills

Start with the [personal assistant](../README.md). It keeps one conversation
per user and can wake up for new events, scheduled work and research results.
The portfolio and briefing labs keep their conversations, schedules and
memory separate from the personal assistant. Open **Examples → Session lab** to try them. Use
**Back to assistant** to return to the personal assistant.

[CLI walkthrough](#cli-walkthrough) · [Model providers](#model-providers) ·
[Model routing](#model-routing) · [Reading the code](#reading-the-code) ·
[Article to code](#article-to-code) · [Recovery drills](#recovery-drills) ·
[Design notes](#design-notes) · [Tests](#tests)

## Run the original examples

### CLI walkthrough

Run the commands from the repository root with Temporal and the worker running.
If you used the launcher, copy the [local connection settings](../README.md#recovery-drills)
into the CLI terminal first. Use the same shell throughout each example. The first command creates a fresh
demo user so a second walkthrough has its own reports and delivery history.
Keep the same IDs when retrying an individual submission.

```bash
person="portfolio-$(date +%s)-$$"
uv run agent portfolio feed "$person" --scenario routine
uv run agent portfolio check "$person" --id "check-$person-first" --wait
uv run agent portfolio status "$person"
uv run agent portfolio report "$person" --id "report-$person-first" --wait
uv run agent outbox "$person"
```

The report can finish handing off the message before delivery finishes.
Repeat the outbox command until you see the report. Next, set up hourly
checks and a daily report, then trigger a check against the urgent fixture.

```bash
uv run agent portfolio schedule "$person" --at 07:00 --tz America/Los_Angeles
uv run agent portfolio feed "$person" --scenario urgent
uv run agent portfolio check "$person" --id "check-$person-urgent" --wait
uv run agent outbox "$person"
```

The synthetic feed shows an 8% drop in ALFA. The model classifies the move
using the prompt and published preferences. An urgent finding starts an
independent delivery Workflow. Routine findings wait for the morning report.
Use the same demo user in **Examples → Portfolio** to inspect both.

Remove the two recurring Schedules when you finish. Checks, reports and
deliveries already in progress can still finish.

```bash
uv run agent portfolio cancel "$person"
```

For a one-off check, add `--in 30s` to `portfolio check`. Its Workflow starts
after a delay and records progress across several steps. The smaller
`uv run agent schedule alice --in 30s` example delays a single Standalone
Activity. The alternative `--at` accepts a timestamp with a time zone and
uses its full UTC value in the Activity ID.

### Import a snapshot

Load the routine fixture and save the printed JSON as a starting point.

```bash
uv run agent portfolio feed alice --scenario routine > snapshot.json
```

Edit `snapshot.json`. Use a new `snapshot_id` for a new quote event and keep
`positions` at the top level. In `agent portfolio status alice`, this same
object appears under `source`.

```bash
uv run agent portfolio feed alice --file snapshot.json
uv run agent portfolio status alice
```

### Watch a preference take effect

Tell **Session lab** a preference and open **Memory**. A batch started by that chat
begins processing after three messages or five minutes, whichever comes
first. Wait for the new published revision before requesting another briefing
or portfolio check. This command starts a one-message batch for a user with no
consolidation running.

```bash
uv run agent feedback alice "Only alert me on moves of 10% or more." --batch-size 1 --id alice-alert-threshold
uv run agent job feedback-alice/alice-alert-threshold --wait
uv run agent memory alice
```

Temporal accepts feedback as a Standalone Activity. Reuse the ID and inputs
when retrying the submission. The job finishes once the worker saves the
interaction and signals the consolidation Workflow. Check memory again if
publication is still running. Portfolio checks read the published notes. Morning reports assemble saved
findings without another model call.

### Inspect a conversation in Temporal

Open **Temporal** in the assistant sidebar for the owner’s Workflow or **Research details → Inspect this research in Temporal** for one helper. The helper has its own history, so you can see its draft and verification complete independently.

If the bundled Temporal UI opens a blank page, inspect the same history with the CLI. Set the [local connection variables](../README.md#recovery-drills) first. For a different demo user, replace `alice` below. For a research run, copy the Workflow ID after `/workflows/` in the link.

```bash
temporal workflow show --address "$TEMPORAL_ADDRESS" --workflow-id assistant-alice
```

Look for a timer after setting a goal, or a child Workflow start after asking for background research. History can contain message text and model inputs. Review it before sharing.

The owner Workflow accepts Signals while its worker is offline. An interactive
submission normally gets an Update response. If that response times out, the
web app sends a Signal with the same event ID and returns HTTP 202 once Temporal
accepts it. A Query or a decision such as approval needs a worker. After a 503,
refresh to check whether the decision took effect before trying again.

### Upgrade an existing assistant

New checkouts skip this step. For an assistant started on the earlier SQLite
inbox version, keep the original Temporal namespace, task queues and
`AGENT_DATA_DIR` together.

1. Stop submitting events. Let old turns, deliveries and research helpers finish.
   Stop the old clients and workers. Back up the application data and, if using
   the launcher, the stopped local Temporal server's database.
2. Start the new worker and web app. Open each existing conversation. Its first
   wake-up runs [a one-time import](../src/always_on_agents/assistant_upgrade.py).
   Refresh if the browser says the upgrade is still in progress. A scheduled
   wake-up can also trigger the import.
3. Check goals, permissions, pending reviews and completed messages. The Workflow
   keeps its ID. The importer leaves the old tables intact and copies completed
   rows without sending anything. New decisions live in the Workflow. Running an
   old worker against the upgraded histories is unsafe.

The importer refuses to truncate an oversized backlog. If the old installation
has more than 1.5 MiB of open work, drain it there before cutover. For a fleet
rollout, test representative histories and isolate worker versions during the
transition. The [upgrade tests](../tests/test_assistant_upgrade.py) exercise
waiting conversations from the previous example.

Restart workers freely. Keep the Temporal history for each owner. A terminated
conversation cannot be restarted under the same ID while Temporal retains the
closed execution. If the namespace was cleared or retention has elapsed, restore
the paired backups or choose a fresh owner ID. A transcript alone cannot recover
pending work or permissions.

If you call the Python helpers directly, remove the store argument from
`app.write_workspace_file` and `app.record_interaction`. Feedback now returns
an Activity handle. Await `handle.result()` for confirmation of the write and
notification. The [adapter guide](use-a-pattern.md#submit-an-owner-message)
shows the new asynchronous conversation entry points.

### Web frontend

The web app is a FastAPI layer over the same helpers the CLI uses. The frontend
is plain HTML and JavaScript with no build step. Run it on localhost. The demo
user field selects local data, and the web app has no sign-in. Set
`TEMPORAL_UI_URL` if you run the Temporal UI at a different address.

- In **Examples → Session lab**, try “Research competitor pricing in the background.” You can
  keep chatting while the helper works. Its answer comes back to the same
  conversation. Try “Remind me to check prices in five minutes” followed by
  “Cancel that reminder.” You can also schedule a one-off briefing or move a
  recurring one. [See how a conversation wakes up](#what-wakes-a-conversation).
  Each message shows whether it started a turn, joined one, or went into the
  queue. Before sharing a report, the assistant asks you to approve the exact
  content and recipient.
  **Disconnect** and **Reconnect** show the stream picking up from the last
  event you saw, the same way a browser resumes with `Last-Event-ID`. The
  browser keeps an unsent draft and lets you return to a recent session to
  answer an approval. If the send response is lost, retrying the same draft
  uses its original message ID.
- **Portfolio** shows the source data, schedules, saved findings and deliveries. Ask in **Session lab**, "Check
  my portfolio every hour and send a report at 7am America/Los_Angeles" or
  "Send my portfolio summary now". A saved finding and a delivered message
  are shown separately.
- **Briefings** shows a countdown for each scheduled Standalone Activity,
  the weekly Schedule, recent briefing Workflows, reports and the outbox. To get a briefing, ask
  **Session lab** for one now or every week.
- **Memory** shows curated notes and the progress of each batch through
  preparation and publication. Messages sent in **Session lab** supply the source material.
- In **Workspace**, start the VM pool, open a workspace, write files, and watch
  save-and-release, then restore when you open it again.
- In **Operations**, inject faults, see operator alerts, and read the operation
  log, with repeated attempts highlighted. When memory publication runs out of
  retries, its alert has a **Retry publication** button that signals the
  Workflow Run and the saved batch named in the alert.

### Local data

The sample saves reports, memory, the outbox, workspace files, and snapshots
under `.data/`. Set `AGENT_DATA_DIR` to use another directory. Run the worker,
web server, and CLI with the same data directory and Temporal namespace.

The default dev server keeps Temporal execution state in memory. Start with a
database file if you want to retain execution history across server restarts.

```bash
mkdir -p .data
temporal server start-dev --db-filename .data/temporal.db
```

Use synthetic inputs in the demo. The configured model provider receives model
requests, and Temporal retains execution payloads in history. The demo outbox
records email delivery locally. Only the [optional Slack bridge](slack.md) posts real DMs.

### Model providers

On a fresh checkout, `bash scripts/run-local.sh --setup` prompts for keys without
echoing them, creates an owner-only `.env` file and starts the app. It refuses to
overwrite an existing file. You can also supply the keys through the environment.

With only `OPENAI_API_KEY`, all six tasks use OpenAI. With only
`ANTHROPIC_API_KEY`, they use Claude. With both keys, every task starts on
Claude and can retry a temporary failure on OpenAI. The retry can include the
same conversation, files and tool results. With neither key, the worker tries
the Claude SDK's existing sign-in.

Setting `AGENT_MODEL_PROVIDER` or any `AGENT_ROUTE_*` turns off automatic
selection. Each task then uses its configured route or the explicit default,
which is Claude when omitted. This lets you restrict a provider to a single
task. Restart the worker and web server together after changing settings.

| Provider | Credentials | Model setting (default) |
|---|---|---|
| `anthropic` (default) | `ANTHROPIC_API_KEY` or an `ant auth login` profile | `AGENT_CLAUDE_MODEL` (`claude-opus-5-5`) |
| `bedrock` | `AWS_REGION`, plus `AWS_BEARER_TOKEN_BEDROCK` or standard AWS credentials (environment, profile, SSO). Run `uv sync --locked --extra bedrock` first. | `AGENT_BEDROCK_MODEL` (`anthropic.claude-opus-5-5`) |
| `openai` | `OPENAI_API_KEY` | `AGENT_OPENAI_MODEL` (`gpt-6.2-sol`) |
| `ollama` | A local Ollama server with the model installed. Set `AGENT_OLLAMA_URL` if the server uses a different loopback address than `http://127.0.0.1:11434`. | `AGENT_OLLAMA_MODEL` (`gemma4:e2b`) |

Before polling, the worker checks every distinct primary and backup the routes use.
For Claude and OpenAI it looks up the model. For Bedrock it checks the AWS libraries,
region and credentials locally. For Ollama it checks the list of locally installed
models. It never downloads a model. A failing check stops startup, even for a
backup. These checks do not exercise inference, tools or structured output.

The worker, CLI, and web server load `.env` from the current directory. Shell
variables take precedence over values in that file. When signing in with
`ant`, clear any stale `ANTHROPIC_API_KEY` that would override the sign-in.

#### Shared provider behavior

- Hosted model SDKs use `max_retries=0`. Ollama uses a direct HTTP request.
  Temporal handles Activity retries.
- Errors are classified as retryable (429, 5xx, connection) or not (400,
  401, 403, 404, and OpenAI's `insufficient_quota`). `retry-after` becomes
  the next retry delay.
- The hosted clients set reasoning effort. Memory proposals use structured output.

#### Provider details

- The [Ollama client](../src/always_on_agents/llm_ollama.py) calls a loopback server.
  Use locally installed models with structured output support and, for the tool
  examples, tool calling. It constrains personal turns to a decision followed,
  when needed, by a second request for the chosen action’s fields. Both requests
  share one Activity retry boundary. A retry can repeat both. On a laptop,
  loading a different model can take longer than generating a short reply.
- The **Claude API** adapter opts into server-side refusal fallbacks (`fallbacks: "default"`).
- The **Bedrock** adapter uses Anthropic's Bedrock client (`AsyncAnthropicBedrockMantle`).
  Server-side fallbacks aren't offered there, so the SDK's client-side
  fallback middleware retries a refused request on Claude Opus 4.8. The
  Bedrock adapter has no automated tests.
- The **OpenAI** adapter uses the Responses API with `store=False`. The conversation
  stays in the Claude message format in Workflow state, and
  [`llm_openai.py`](../src/always_on_agents/llm_openai.py) translates each
  request and reply. Encrypted reasoning items are carried in the
  conversation, so the model keeps its reasoning across tool calls. A refusal
  fails the turn without a retry, as it does on Claude when every fallback
  declines.

Because the format in Workflow state doesn't change, you can switch provider
with sessions still open. Each adapter skips the blocks only the other
provider can read.

### Model routing

The agent knows which job it is doing before it calls a model. The
[router](../src/always_on_agents/routing.py) reads that job from
`ModelRequest.purpose` inside an Activity. It looks up a configured route
without another model call. The Workflow and its event history keep the
same data format.

| Setting | Calls it controls |
| --- | --- |
| `AGENT_ROUTE_PERSONAL` | Built-in assistant turns, including incoming events, reminders, the morning brief and presentation of the research result |
| `AGENT_ROUTE_RESEARCH` | The helper’s draft and verification, SA prototype drafts and research summaries in the original examples |
| `AGENT_ROUTE_SESSION` | Account questions, meeting notes and the interactive Session example |
| `AGENT_ROUTE_BRIEFING` | The separate Briefings example |
| `AGENT_ROUTE_MEMORY` | Memory consolidation |
| `AGENT_ROUTE_PORTFOLIO` | Analysis of the portfolio evidence |

Leave a setting out to keep the default. Specify `provider/model` to override it.
An optional second `provider/model` after a comma names the backup. For instance,
`AGENT_ROUTE_RESEARCH=ollama/gemma4:26b,ollama/gemma4:e2b` keeps research on
the local server and uses the smaller model if the larger one becomes unavailable.
To keep other work local, set `AGENT_MODEL_PROVIDER=ollama`. For hosted research, set `AGENT_ROUTE_RESEARCH=openai/gpt-6.2-sol`
and configure its credentials. **Each selected provider can receive the inputs for
that step**, including source documents and recent messages. Check both destinations
before enabling a backup. A chat message cannot change the routing table.

**What happens on a retry.** Suppose the draft succeeds and the verification
provider times out. The router sends a final Activity heartbeat identifying
the failed step, route and attempt. Temporal schedules the retry. On the next
attempt the worker uses the
backup and reuses the recorded draft. If the backup also has a temporary outage,
later attempts stay on the backup until the Activity runs out of retries. A new
request starts with its primary. The router has a four-minute deadline per model
call so a stalled request can be recorded before a five-minute Activity expires.

Only recorded rate limits, connection errors, timeouts and retryable HTTP errors
qualify. A valid rate-limit delay carries through to Temporal. A tool failure,
a worker that disappeared before recording the error, a refusal, invalid credentials
or an invalid plan does not select a backup. Claude’s own refusal handling is
separate. Calling the router outside an Activity makes one primary attempt.

**How to check.** Start the worker and web app with the same settings and shared
application database. **Models** shows the web app’s configuration. Expand an
entry in **Activity** to see successful responses recorded by the worker, including
the attempt number. Older entries may have no model information. The operation log
records `model_call` for attempts and `model_response` for answers. Route metadata
contains model identifiers and purpose. Keep secrets in provider credentials and
sensitive input out of step IDs. The router reads the previous heartbeat from
Temporal. Losing a local operation log cannot change its choice. If an adapter
overwrites the failure heartbeat with a progress update, the retry uses the
primary. Across machines, use shared storage for transcripts and receipts.

Run this test to interrupt verification and replay both Workflows. It uses a local
Temporal server and simulated provider responses.

```bash
uv run --locked pytest -q tests/test_routing.py::test_research_route_and_recovery_on_real_temporal
```

### Temporal Cloud

Start the worker and web server in separate terminals for Cloud. The
[local launcher](../scripts/run-local.sh) always uses its own dev server and
the `default` namespace.

The worker, CLI, and web server use Temporal's standard environment
configuration. Set `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, and
`TEMPORAL_API_KEY`, or use a TOML profile. Use a namespace with Standalone
Activities available for the briefing and timer examples.

## Article to code

These examples accompany [The Durable Execution behind always-on agents](https://temporal.io/blog/the-durable-execution-behind-always-on-agents).
For a concrete starting point in an existing codebase, see
[Use a pattern in your project](use-a-pattern.md).

| Article section | Pattern | Code |
|---|---|---|
| Accept work while the worker is offline | Signals carry events directly to the owner Workflow. Updates return decisions. Queries let the browser reconnect. | [Client](../src/always_on_agents/assistant.py), [conversation](../src/always_on_agents/workflows/assistant.py) |
| Keep approvals with the conversation | Apply current rules to the exact proposal. Carry pending reviews across Continue-As-New. Publish the decision and any local delivery in one transaction. | [Decision logic](../src/always_on_agents/agent/assistant_state.py), [transcript](../src/always_on_agents/transcript.py) |
| Schedule work and delivery independently | Separate Schedules trigger hourly checks and a daily report in the user's time zone. Both skip overlapping runs, with separate catch-up windows. | `set_portfolio_schedules` in [`scheduling.py`](../src/always_on_agents/scheduling.py) |
| Deliver results when they matter | Save findings first. Urgent alerts start independent delivery Workflows. Routine findings wait for a report. Reports use a fixed batch and label alerts that were already delivered. A late alert is suppressed if a report covered it. | [`workflows/portfolio.py`](../src/always_on_agents/workflows/portfolio.py), [`activities/portfolio.py`](../src/always_on_agents/activities/portfolio.py), `AppStore.deliver_portfolio` |
| Submit work the same way, now or later | A Standalone Activity with a start delay. Now and later share one path, with no timer table or due-work poller. | [`scheduling.py`](../src/always_on_agents/scheduling.py) `schedule_briefing`, [`activities/agent.py`](../src/always_on_agents/activities/agent.py) `run_briefing_turn` |
| | List or cancel a one-off reminder. The delayed Activity signals the session when due. Only a pending timer can start a turn. | `SessionWorkflow._set_timer`, `_cancel_timer`, `AgentActivities.wake_session` |
| | A recurring Schedule that starts a Workflow per run. Delivery is its own Activity with its own retries. The assistant sets, moves, and cancels it from chat. | `set_weekly_briefing_schedule`, tools `set_weekly_briefing` / `get_weekly_briefing` / `cancel_weekly_briefing`, [`workflows/briefing.py`](../src/always_on_agents/workflows/briefing.py) `BriefingTurnWorkflow` |
| Choose how much work a retry will repeat | In the **whole-turn** version, one Activity wraps a whole turn, and the agent runtime keeps its own loop. | `run_briefing_turn` + [`agent/runtime.py`](../src/always_on_agents/agent/runtime.py) |
| | In the **fine-grained** version, the Workflow runs the loop. Each model call and external tool execution gets its own Activity. | [`workflows/agent_loop.py`](../src/always_on_agents/workflows/agent_loop.py) `WorkflowAgentLoop` |
| | A briefing collects research in the current turn. Chat delegates the same work and resumes when the helper signals its job ID. | [`ResearchWorkflow`](../src/always_on_agents/workflows/briefing.py), [`SessionWorkflow.research_ready`](../src/always_on_agents/workflows/session.py), [research tools](../src/always_on_agents/agent/tools.py) |
| | Separate task queues for interactive, scheduled, and background work. | [`config.py`](../src/always_on_agents/config.py), [`worker.py`](../src/always_on_agents/worker.py) |
| Manage the workspace between turns | A long-running Workflow manages ready VMs, claims, health checks, orphan cleanup and creation rate limits. Continue-As-New bounds its history. | [`workflows/workspace.py`](../src/always_on_agents/workflows/workspace.py) `WorkspacePoolWorkflow` |
| | Portfolio checks claim a workspace exclusively, restore earlier files, run analysis code, save input/calculation/finding files, snapshot, then release. A second check for the same user retries its claim without holding up another workspace. | `PortfolioCheckWorkflow`, `PortfolioActivities.prepare_portfolio_check` |
| | Wait until idle, save files, record the snapshot, then release the VM. Restore when work returns. | `WorkspaceLeaseWorkflow` |
| Update memory after the conversation ends | Batch by count or time. Preparation saves a proposal under a stable batch ID. Publication commits it with its coverage in one transaction. | [`workflows/memory.py`](../src/always_on_agents/workflows/memory.py), [`activities/memory.py`](../src/always_on_agents/activities/memory.py), [`store.py`](../src/always_on_agents/store.py) `publish_batch` |
| | A fixed Workflow ID per user with the Fail conflict policy, plus a nightly Schedule with Skip overlap. | [`app.py`](../src/always_on_agents/app.py) `consolidate_now`, `ensure_nightly_memory_schedule` |
| Define retries and cleanup alongside the work | A portfolio check saves files and releases its workspace even if analysis fails. Memory publication asks an operator and waits after retries run out. Approval deadlines expire and trigger cleanup. | `PortfolioCheckWorkflow.run`, `MemoryConsolidationWorkflow._publish`, `SessionWorkflow._approval_gate` |
| Keep approvals with the session | One Workflow per session. Accepting a message is separate from finishing it. Messages start, join, or queue. Approval is tied to exact parameters and rechecked when the action runs. Clients reconnect by event offset. Chat can start checks, manage portfolio schedules, collect reports, and feed memory. | [`workflows/session.py`](../src/always_on_agents/workflows/session.py), [`agent/tools.py`](../src/always_on_agents/agent/tools.py) |
| Start small and test recovery | Fault injection, an operation log, recovery drills, and tests. | [Recovery drills](#recovery-drills), [`tests/`](../tests) |

The session Workflow is a small, self-contained version of the patterns in the
experimental [Temporal Agent Kit](https://github.com/temporal-community/temporal-agent-kit).
It does not depend on the Kit.

## Architecture

The following diagrams trace the labs. For the main app, see [what wakes the personal assistant](../README.md#what-wakes-a-conversation).

### Scheduled checks and delivery

An hourly Schedule identifies the user. Each check reads the latest quotes and
published preferences when it runs, then saves those inputs under its check ID.
If a retry runs after the feed changes, it still analyzes the same snapshot.
The next check reads the new one.

```mermaid
flowchart LR
    chat[Chat] --> session[Session Workflow]
    session --> check[Portfolio check Workflow]
    hourly[Hourly Schedule] --> check
    check --> pool[Workspace pool Workflow]
    check --> analysis[Restore files → pin inputs → calculate → model → save finding]
    analysis --> cleanup[Snapshot files → release workspace]
    analysis --> findings[(Saved findings)]
    analysis -->|urgent| delivery[Independent delivery Workflow]
    morning[Morning Schedule] --> report[Pin report batch]
    findings --> report
    report --> delivery
    delivery --> ledger[(Delivered messages and coverage)]
    ledger -->|already alerted / already covered| delivery
    session --> memory[Prepare memory → publish revision]
    memory --> analysis
```

The portfolio check releases its workspace after saving the finding and
snapshotting the files. An interactive workspace stays open between edits.
If the idle deadline passes during a write, the lease waits for the write to
finish and starts a fresh idle interval. Explicitly finishing the workspace
stops new edits and saves the ones it already accepted.

### What wakes a conversation

In **Examples → Session lab**, the session runs one turn at a time. Suppose you ask about competitor pricing
and then ask for a reminder while the research is still running.

```mermaid
sequenceDiagram
    actor User
    participant Chat as Session Workflow
    participant Helper as Research Workflow
    participant Timer as Delayed Activity
    User->>Chat: Research competitor pricing
    Chat->>Helper: Start job on the background queue
    Chat-->>User: Research started
    User->>Chat: Remind me to check prices in five minutes
    Chat->>Timer: Schedule wake-up
    Chat-->>User: Reminder set
    Helper-->>Chat: Signal job ID
    Chat->>Helper: Collect the result in the next available turn
    Chat-->>User: Answer with sources
    alt User cancels before the reminder fires
        User->>Chat: Cancel that reminder
        Chat->>Timer: Cancel and confirm the outcome
        Chat-->>User: Reminder cancelled
    else Reminder comes due
        Timer-->>Chat: Signal timer ID
        Chat-->>User: Reminder
    end
```

Before starting the job, the session reserves room for one follow-up turn.
The first signal for that job queues the turn. The session ignores duplicates.
If you're deciding whether to share a report, the answer waits until you
approve, decline, or let the request expire. Only your messages feed memory.

Closing the browser leaves the session running. Explicitly closing the session
leaves the research result on its Workflow, retrievable by job ID. An uncancelled
reminder due after the session ends goes to the user's local outbox.

To try this at your own pace, stop the all-queues worker and run
`uv run agent-worker --queue agent-interactive --queue agent-scheduled`.
Ask both questions in the same chat. Then start
`uv run agent-worker --queue agent-background` in another terminal. Watch
the research finish without sending another message. These commands use
the default queue names and the same data directory.

## Layout

```
src/always_on_agents/
  assistant.py         entry point for a personal assistant event
  transcript.py        completed turns, local deliveries and browser history
  assistant_upgrade.py one-time import for existing conversations
  agent/assistant_state.py  goals, deadlines, approvals and application policy
  agent/personal.py    existing agent function and validation of its proposed actions
  workflows/assistant.py  personal assistant wake-ups, turns and delegation
  activities/assistant.py  call the agent, resolve local time and publish outcomes
  workflows/assistant_research.py  run expensive steps and borrow a workspace
  activities/assistant_research.py  collect, draft, verify, archive and return results
  slack_bot.py         optional Slack owner DM and channel adapter
  scheduling.py        schedule_briefing (Standalone Activity + start delay), Schedules
  app.py               application entry points: record feedback, open workspace, session calls
  worker.py            one worker process for the interactive, scheduled, and background queues
  cli.py               `agent` command for demos and drills
  domain.py            dataclasses passed between clients, Workflows, and Activities
  config.py            settings, queue names and model defaults
  routing.py           select a provider and model by task and Activity attempt
  llm_ollama.py        models served locally by Ollama
  llm.py               model clients: Claude (Claude API or Bedrock), Temporal-friendly error handling
  llm_openai.py        OpenAI models (Responses API), translated to and from the Claude message format
  store.py             the application's own systems, simulated: SQLite memory store, reports,
                       outbox, fake VM provider and snapshots, operation log, fault injection
  agent/               prompts and tools, the in-process agent loop, message helpers
  activities/          portfolio, agent, research, memory, workspace Activities, plus heartbeats
  workflows/           portfolio check/report/delivery, briefing/research, memory, workspace, session
  web/                 FastAPI server and a no-build HTML/JS frontend (`agent-web`)
  web/static/app.js    navigation and page setup, with shared browser helpers in ui.js
  web/static/home.js   personal assistant
  web/static/session.js  session lab
  web/static/reports.js  read-only labs
  web/static/operations.js  workspaces and operations
tests/                 tests against a local dev server
AGENTS.md              rules for coding agents and the commands that check a change (CLAUDE.md imports it)
llms.txt               an index of the patterns, for LLM retrieval
```

## Reading the code

Start with [the personal assistant Workflow](../src/always_on_agents/workflows/assistant.py).
For the original examples, read `workflows/portfolio.py`, `scheduling.py`,
`workflows/agent_loop.py`, `workflows/memory.py`, `workflows/session.py`
and then `workflows/workspace.py`. The module docstrings explain each
pattern and the recovery drills show where its behavior matters.

[AGENTS.md](../AGENTS.md) lists the test commands and repo conventions.
Search for `agent(invariant)`, `agent(trade-off)` and `agent(constraint)`
to find the ordering, identifiers and assumptions that need to survive an
edit. [llms.txt](../llms.txt) indexes the patterns.

## Recovery drills

Use a dedicated local demo and one worker process. The CLI writes faults
to the shared data directory. Another user, scheduled run or helper could
consume one, and crash mode stops the process serving every queue. Keep
the local Temporal service running when you restart a worker.

These drills use the configured model and may incur charges. For repeatable
checks without model access, see [Tests](#tests). Each drill creates a fresh
identifier. Run its commands in one shell and keep the worker in a separate
terminal.

- `uv run agent fault` lists active faults. `uv run agent fault --clear`
  clears them for the entire demo. Check for leftover faults between drills.
- `uv run agent fault POINT COUNT` injects retryable errors. Add
  `--mode crash` only when you intend to stop the worker. See
  [the available fault points](../src/always_on_agents/store.py).
- `uv run agent ops --key PREFIX` lists operations and attempt numbers.
  Add `--op model_call` or `--op tool:write_report` to narrow the results.

### Portfolio delivery after an outage

```bash
person="outage-$(date +%s)-$$"
uv run agent portfolio feed "$person" --scenario urgent
uv run agent fault deliver 3
uv run agent portfolio check "$person" --id "check-$person" --wait
uv run agent ops --op portfolio:model --key "check-$person"
uv run agent ops --op portfolio:delivery_attempt
```

If the model classifies the finding as urgent, the check hands off delivery
and finishes. Restart the worker while delivery backs off. Repeat the
following commands until the alert appears. Look for the message ID from
this check in the delivery log.

```bash
uv run agent ops --op portfolio:delivery_attempt
uv run agent ops --op portfolio:model --key "check-$person"
uv run agent outbox "$person"
```

Delivery retries reuse the saved finding. A crash before Temporal recorded
the model result could still repeat inference. If the finding was routine,
there is no alert to wait for. Clear unused faults before continuing.

```bash
uv run agent fault --clear
uv run agent portfolio report "$person" --id "report-$person" --wait
uv run agent outbox "$person"
```

Check the outbox again if delivery is pending. The report labels an already
delivered alert **Already alerted**. If a report covers the finding first,
a later alert is suppressed. Rechecking the same feed event uses the same
notification ID. Change the snapshot to simulate a new event.

To test a different boundary, arm `uv run agent fault save_finding 2`
before a fresh check. Only the write should retry once Temporal has recorded
the model response. With `uv run agent fault after_delivery 1`, the local
outbox commits before the Activity fails. Its retry finds the existing
message ID.

Each check saves its inputs, calculations and finding in a workspace.
Cleanup snapshots the files before releasing the workspace, including
after a model failure. The pool keeps some VMs ready for later work.

### 1. Restart the worker before a scheduled wake-up

```bash
person="wake-$(date +%s)-$$"
uv run agent schedule "$person" --in 60s --due monday
```

Stop the worker with Ctrl-C before the minute passes. Leave it down until
the job is due, then inspect the job in the original shell.

```bash
uv run agent job "briefing-$person-monday"
```

Temporal still has the job. A worker has yet to start an attempt. Restart
`uv run agent-worker` in its own terminal, then wait for the result.

```bash
uv run agent job "briefing-$person-monday" --wait
uv run agent outbox "$person"
```

A healthy first attempt can complete even though no worker was available
at the due time.

### 2. Interrupt a turn after an expensive model call

```bash
person="crash-$(date +%s)-$$"
uv run agent fault after_model_call 1 --mode crash
uv run agent turn "$person" --id "turn-$person"
```

Leave the CLI waiting. The worker exits after the first model call returns
but before Temporal records its result. Restart `uv run agent-worker` in
the worker terminal. The Activity has a 30-second heartbeat timeout. Once
the turn finishes, inspect the attempts.

```bash
uv run agent ops --key "turn-$person"
```

Look for two attempts at the first model call, whose key ends in `#0`.
Later calls should appear once unless another failure occurred. If you
disconnected the CLI, rerun the same `turn` command with the original user,
turn ID and delivery option to reattach to the retained execution.

### 3. Compare whole-turn and per-call retries

First, fail the report write inside a Standalone Activity. Wait for the job
to finish before injecting the next fault.

```bash
person="retry-$(date +%s)-$$"
uv run agent fault write_report 1
uv run agent schedule "$person" --due coarse
uv run agent job "briefing-$person-coarse" --wait
uv run agent ops --key "briefing-$person-coarse"
```

The write failed before delivery committed. The first retry begins after a
ten-second backoff and runs the agent loop again. Look for model calls under
attempt 2. A real model may pick different tools on its second attempt.
If the model skipped the write, clear the unused fault.

Now run the same exercise with one Activity for each model and tool call.

```bash
uv run agent fault --clear
uv run agent fault write_report 1
uv run agent turn "$person" --id "turn-$person-fine"
uv run agent ops --key "turn-$person-fine"
uv run agent outbox "$person"
```

Look for two attempts at the same `tool:write_report` and one execution of
each recorded model call. With successful delivery, the outbox has one
briefing for each job.

A lost acknowledgment **after** delivery commits behaves differently. The
whole-turn Activity reads the original reply, report ID and model-call count
from a receipt the local provider saved with the message. It can return that
result without another inference. The fine-grained Workflow retries only
delivery. [The recovery tests](../tests/test_briefing_recovery.py) check both
paths and reject conflicting requests for an existing ID.

### 4. Recover a memory publication

```bash
person="memory-$(date +%s)-$$"
uv run agent fault publish_memory 3
uv run agent feedback "$person" "Lead with the decisions that need my attention." --batch-size 1
```

The feedback command returns after submitting the interaction. Repeat the
following checks until the memory revision advances.

```bash
uv run agent memory "$person"
uv run agent ops --key "memory-consolidation-$person/"
```

Look for four publication attempts against one prepared proposal. A healthy
model call runs once because the failed writes reuse that proposal.

To exercise escalation, repeat the setup with a fresh user and
`uv run agent fault publish_memory 100` in place of the three failures.
After eight attempts, `uv run agent alerts` shows an operator alert and
`uv run agent memory "$person"` shows `waiting_for_operator`. Another
`uv run agent consolidate "$person"` cannot start while this one is open.
After confirming that state, remove the fault and resume publication.

```bash
uv run agent fault --clear
uv run agent retry-publication "$person"
uv run agent memory "$person"
```

The previous revision stays available until the saved proposal publishes.

### 5. Reconnect to a pending approval

Create a report and open a fresh Session lab conversation.

```bash
person="review-$(date +%s)-$$"
session="session-demo-$person"
uv run agent turn "$person" --id "turn-$person"
uv run agent session start "$session" "$person"
uv run agent session send "$session" "Please share my report with frank@example.com" --id share-request
uv run agent session follow "$session"
```

When `approval_requested` appears, check the recipient, content and digest.
Note the number in brackets on the last event, then press Ctrl-C to
disconnect. You can restart the worker while the approval waits.
Replace `4` with the number you saw. An empty result means no newer events
have arrived.

```bash
last=4
uv run agent session follow "$session" --since "$last" --once
uv run agent session approve "$session"
uv run agent session follow "$session" --since "$last"
```

After the assistant confirms the share, press Ctrl-C again and check the
local outbox. The original briefing and the approved share are distinct.

```bash
uv run agent outbox "$person"
uv run agent session close "$session"
```

Look for one `share:` message. The demo sends no email. The approval pins
the exact report, so edits or newer reports cannot change the approved
content. A retry can recognize a committed share even after its deadline.
To see an approval expire, repeat the drill with a fresh session and
`--approval-timeout 30s` on `session start`. Skip the approval and watch the
expiry notice.

During a running turn, `session send` reports `joined` in auto mode or
`queued` with `--mode queue`. The session records messages for memory in
acceptance order, including corrections offered while approval is pending.
Retry the same message with its original `--id`. After closing a session,
use a fresh session ID. Temporal rejects a completed session's ID while it
retains that history.

### 6. Restore a released workspace

```bash
ws="notes-$(date +%s)-$$"
uv run agent pool start --target 2 --tick 5
uv run agent workspace open "$ws" --idle 20s
uv run agent workspace write "$ws" notes.md "Lead with decisions"
```

After 20 idle seconds, check for `released`. Wait for that state before
reopening the same workspace.

```bash
uv run agent workspace status "$ws"
uv run agent ops --op workspace:snapshot
```

```bash
uv run agent workspace open "$ws" --idle 20s
uv run agent ops --op workspace:restore
```

The lease drains accepted writes before snapshotting on idle, finish or
graceful cancellation. It rejects new edits once saving starts. Each
allocation includes the owner's Workflow Run ID, which prevents a late
write, release or cleanup from affecting the next owner. The web app
checks the same ID before previewing live files.

The pool answers each claim Update immediately. A busy workspace causes
the caller's claim Activity to retry, leaving the controller available to
serve other workspaces and Continue-As-New. If the pool was already
running, the start command keeps its original configuration.

Two optional checks exercise cleanup in the local provider.

- `uv run agent vm leak` creates a VM outside the pool. The controller
  should remove it on a reconciliation pass.
- `uv run agent vm break VM_ID` marks a ready VM unhealthy. Get a test VM
  ID from `uv run agent vm list` and watch the controller replace it.

## Design notes

Temporal can run an Activity more than once. The sample uses the following keys to prevent duplicate effects.

| Effect | Key |
|---|---|
| Personal assistant message | The owner and event ID identify one turn. An Update can report duplicate or conflicting input. A Signal acknowledges intake only. The Workflow checks queued and recent IDs, and the agent Activity skips events already in the completed transcript. |
| Personal assistant email | The local provider commits the outcome and a message ID derived from the owner and triggering event in one transaction. |
| Report write | turn ID (the Workflow ID or Standalone Activity ID) |
| Briefing delivery | `{turn_id}:delivery`. A whole-turn receipt commits atomically with the local message and freezes the delivered report. |
| Portfolio check | a stable caller-supplied Workflow ID. Reuse returns the existing run |
| Urgent portfolio alert | user plus a hash of the feed snapshot. Repeated checks share one notification ID |
| Morning report | a fixed batch of saved check IDs, pinned under the report Workflow ID. Coverage commits with delivery |
| Portfolio delivery | independent child Workflow with `ABANDON` parent-close policy. The local provider commits message ID and coverage in one transaction |
| Sharing a report | the approval ID. A retry can confirm a previously recorded share after the deadline. A new share requires an unexpired approval. |
| Chat send and source interaction | The client reuses its message ID on retry. Exact retries share an Update ID. The session rejects changed text or delivery mode for a retained message ID. The source record is keyed by session and message ID. |
| Personal research | `assistant-research-{task_id}` identifies the helper. Its return Signal uses `research:{task_id}` across retries and owner Workflow runs. |
| Session lab research job | `research-{turn_id}-{tool_use_id}`. A replayed tool submission returns that job, including once it has ended. |
| Session wake-up | Each timer ID names a delayed Activity. Cancellation checks the job's outcome before confirming. A late or repeated signal cannot recreate a removed timer. |
| VM creation | a request id generated by the pool. The provider deduplicates on it |
| Workspace ownership | the owner Workflow Run ID fences file operations and cleanup through the local provider |
| Workspace save | a stable snapshot ID for the owner run |
| Workspace file edit | lease Run ID plus Update ID. Accepted edits finish before snapshot and release. |
| Memory batch | `{workflow_id}/{run_id}/batch-{n}`: a retry reloads the same snapshot and saved proposal |
| Memory publication | one transaction that also checks the base revision. Publishing twice returns the first result. A stale batch is never published. |

Memory batches process at most 50 interactions at a time. After publication,
the Workflow checks the stored backlog and drains further batches without
waiting for another user message. A notification that arrives while a batch is
being prepared or published prompts another check of the store, even if that
batch found no work. A nightly or manual run can also recover interactions
whose notifications were missed.

**Heartbeats.** Model calls can take minutes, so their start-to-close timeouts
are long. Activities that wait on slow calls heartbeat every few seconds with a
30-second heartbeat timeout, so a dead worker is noticed quickly (drill 2).

**Determinism.** Workflow code makes no I/O calls and never reads the clock or
random numbers directly. Model output is an Activity result, so replay reuses
the recorded decision. Tests replay the recorded history of each Workflow type
against the current code.

Captured histories from commit `7c7118c` also replay the original session,
memory, and workspace paths against the updated code. They exercise these
specific histories. They do not prove compatibility with every older run.
An approval already pending from code that did not pin report content is
rejected safely at execution and needs a fresh request before it can share.

**Session context.** The session keeps a byte-bounded window of recent complete
turns and recent events. The agent loop keeps the current turn's tool calls and
results together. Payload checks catch oversized inputs and results before they
can stall the Workflow. Continue-As-New carries the bounded state, including
pending messages, timers, and research job IDs. Accepted user messages still
feed the separate memory Workflow after their turns leave the recent context window. If a
reconnecting client is behind that window, the stream says where retained
history begins.

**Cost.** Compare the execution histories in drill 3. The whole-turn Activity
can repeat expensive calls before the receipt commits. The per-call version
records more steps and lets a retry reuse earlier results. Estimate model
usage and Temporal usage separately for the workload you intend to run.

**Local services.** `store.py` stands in for the application's database,
compute provider, and object storage. Temporal coordinates those operations.
The application still makes the provider calls. A waiting Workflow does not
suspend a VM or stop its charges. Pool size, idle timeout, and snapshot policy
are application decisions.

The portfolio feed is synthetic unless replaced with an imported snapshot.
The calculations run as Activity code against a local folder representing the
leased VM. This does not launch a remote VM or execute generated code. The
model is real and receives the pinned input, calculated changes, current memory,
recent findings, and recently delivered messages. There is no trading tool.

The outbox is the local email provider and delivery ledger. A production adapter
must honor the message ID at the destination. A database row alone
cannot make a remote send exactly once. Pinning a report does not mark findings
covered. A report cancelled before handoff leaves those findings available.
Overlapping report batches skip findings another report has already delivered.
Temporal's duplicate-ID protection is bounded by history retention.
The application ledger supplies persistent delivery deduplication here.

## Tests

```bash
uv run --locked pytest
```

For the optional [Slack adapter](slack.md) tests, use `uv run --locked --extra slack pytest`.
The suite starts an isolated Temporal dev server using the installed CLI or
the SDK's download. Tests use [a deterministic model fixture](../tests/fake_model.py)
and mock HTTP transports for the Claude and OpenAI clients. Running the tests
requires no model credentials.

- [Personal assistant tests](../tests/test_personal_assistant.py) cover incoming events, worker replacement, consent and repeated submissions.
- [Routing tests](../tests/test_routing.py) exercise primary and backup selection and recovery during research.
- [Research tests](../tests/test_assistant_research.py) cover helper recovery and duplicate delivery.
- Scheduling tests cover delays, duplicate submissions, and Worker restarts.
- Recovery tests compare whole-turn retries with per-Activity retries and
  check that saved analysis and memory proposals survive provider failures.
- Workspace tests cover exclusive leases, cancellation, and save-before-release.
- Session tests cover bound approvals, reconnection, and Continue-As-New.
- [Historical fixtures](../tests/histories/README.md) exercise replay against
  earlier Workflow definitions.

## License

This reference implementation is available under the [MIT License](../LICENSE).
