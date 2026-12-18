# Always-on agents on Temporal

This is a runnable companion to *The Durable Execution behind always-on agents*.
It follows the article's portfolio assistant: check every hour, keep routine
findings for a morning report, and deliver urgent alerts independently. Checks
run analysis code in a workspace, save files before releasing compute, and
read the preferences remembered from earlier conversations.

The holdings and quotes are synthetic. The configured model interprets the
calculated changes. The application decides when to schedule work, deliver
findings, and ask for approval. SQLite and local folders provide the demo's
storage, outbox, VMs, and snapshots. Temporal coordinates the Workflows and
Activities.

The agent runs on Claude (`claude-opus-5-5`) by default, so you need a Claude
API key or an `ant auth login` sign-in to run it. It can also run on Claude
through Amazon Bedrock, or on OpenAI models (see [Model providers](#model-providers)).

[Quickstart](#quickstart) · [Use a pattern in your project](docs/use-a-pattern.md) · [Article to code](#article-to-code) · [Recovery drills](#recovery-drills)

## Quickstart

Install Python 3.12+, [uv](https://docs.astral.sh/uv/), and the
[Temporal CLI](https://docs.temporal.io/cli). The sample uses Standalone
Activities. The quickstart was verified with Temporal CLI 1.9.1.

Clone the repository and install its locked dependencies.

```bash
git clone https://github.com/temporal-sa/always-on-agents.git
cd always-on-agents
uv sync --locked
```

For Claude, install the `ant` CLI and run `ant auth login`. Complete sign-in
in your browser and select a Claude Console workspace with access to the
configured model. [Claude CLI setup](https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart)

If you use an API key, copy `.env.example` to `.env` and add
`ANTHROPIC_API_KEY` there. See [Model providers](#model-providers) for Bedrock
and OpenAI configuration.

Start these commands in three terminals from the repository root.

```bash
temporal server start-dev
```

```bash
uv run agent-worker
```

```bash
uv run agent-web
```

Open [the assistant](http://127.0.0.1:8000/). Send **Check my portfolio now**
and open **Portfolio** to see the saved finding. Go back to the assistant and
send **Send my portfolio summary now**, then check the local delivery ledger
on the Portfolio page. The [Temporal UI](http://localhost:8233/) shows the
underlying Workflows, Activities, and Schedules.

To see a job survive a stopped worker, [schedule a briefing and stop the worker
before it's due](#1-restart-the-worker-before-a-scheduled-wake-up). The job
stays scheduled in Temporal and runs once when the worker comes back.

### CLI walkthrough

With Temporal and the worker running, check the routine feed, read the finding,
and start a report.

```bash
uv run agent portfolio check alice --id portfolio-check-alice-first --wait
uv run agent portfolio status alice
uv run agent portfolio report alice --id portfolio-report-alice-first --wait
```

Create the hourly check and morning report schedules, then switch to the
synthetic urgent feed to see how an alert runs independently.

```bash
uv run agent portfolio schedule alice --at 07:00 --tz America/Los_Angeles
uv run agent portfolio feed alice --scenario urgent
uv run agent portfolio check alice --id portfolio-check-alice-urgent --wait
uv run agent outbox alice
```

Routine findings wait for a report. The `urgent` fixture produces an 8% ALFA
drop, and the model classifies it using the prompt and remembered preferences.
An urgent finding starts a separate delivery job. `--wait` waits for the check
or report Workflow. Run `agent outbox alice` again if delivery is still pending.

Reuse `--id` when retrying a submission. To schedule a one-off check, add
`--in 30s`; it uses a delayed Workflow start because the check has several
recovery boundaries. The smaller `agent schedule alice --in 30s` demo still
uses the article's Standalone Activity helper. `agent schedule --at` requires
a timezone-aware timestamp and normalizes it to UTC without truncating the ID.

`uv run agent portfolio cancel alice` removes both recurring Schedules. Existing
checks, reports, and delivery jobs continue.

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

Tell the assistant a preference and open **Memory**. A batch started by chat
begins processing after three messages or five minutes, whichever comes
first. Wait for the new published revision before requesting another briefing
or portfolio check. This command starts a one-message batch for a user with no
consolidation running.

```bash
uv run agent feedback alice "Only alert me on moves of 10% or more." --batch-size 1
```

Portfolio checks read the published notes. Morning reports assemble saved
findings without another model call.

### Web frontend

The web app is a FastAPI layer over the same helpers the CLI uses. The frontend
is plain HTML and JavaScript with no build step. Run it on localhost. The demo
user field selects local data, and the web app has no sign-in. Set
`TEMPORAL_UI_URL` if you run the Temporal UI at a different address.

- In **Assistant**, try “Research competitor pricing in the background.” You can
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
- **Portfolio** (read-only): source data, hourly checks and morning-report
  schedules, saved findings, and actual deliveries. Ask the assistant "Check
  my portfolio every hour and send a report at 7am America/Los_Angeles" or
  "Send my portfolio summary now". A saved finding and a delivered message
  are shown separately.
- **Briefings** (read-only): the briefings the assistant scheduled (each a
  Standalone Activity, with a countdown while it waits), the weekly Schedule,
  recent briefing Workflows, reports, and the outbox. To get a briefing, ask
  the assistant, once or every week.
- **Memory** (read-only): the curated notes, and the consolidation Workflow
  moving through batching, preparing, and publishing. What you tell the
  assistant is its source material.
- **Workspace:** start the VM pool, open a workspace, write files, and watch
  save-and-release, then restore when you open it again.
- **Operations:** inject faults, see operator alerts, and read the operation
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
records delivery locally.

### Model providers

`AGENT_MODEL_PROVIDER` picks where the model runs. Set it in `.env` and
restart the worker and the web server.

| Provider | Credentials | Model setting (default) |
|---|---|---|
| `anthropic` (default) | `ANTHROPIC_API_KEY` or an `ant auth login` profile | `AGENT_CLAUDE_MODEL` (`claude-opus-5-5`) |
| `bedrock` | `AWS_REGION`, plus `AWS_BEARER_TOKEN_BEDROCK` or standard AWS credentials (environment, profile, SSO). Run `uv sync --locked --extra bedrock` first. | `AGENT_BEDROCK_MODEL` (`anthropic.claude-opus-5-5`) |
| `openai` | `OPENAI_API_KEY` | `AGENT_OPENAI_MODEL` (`gpt-6.2-sol`) |

The worker checks model access before it starts polling. For the Claude API
and OpenAI, it looks up the configured model. For Bedrock, it checks the AWS
libraries, region, and credentials locally. If the provider rejects the model,
set the model variable above to an ID your account can use.

The worker, CLI, and web server load `.env` from the current directory. Shell
variables take precedence over values in that file. When signing in with
`ant`, clear any stale `ANTHROPIC_API_KEY` that would override the sign-in.

**The same everywhere:**

- Inference clients use `max_retries=0`, so Temporal owns Activity retries.
- Errors are classified as retryable (429, 5xx, connection) or not (400,
  401, 403, 404, and OpenAI's `insufficient_quota`). `retry-after` becomes
  the next retry delay.
- Requests set `effort` explicitly, and memory proposals use structured
  output.

**Different per provider:**

- **Claude API:** opts into server-side refusal fallbacks (`fallbacks: "default"`).
- **Bedrock:** uses Anthropic's Bedrock client (`AsyncAnthropicBedrockMantle`).
  Server-side fallbacks aren't offered there, so the SDK's client-side
  fallback middleware retries a refused request on Claude Opus 4.8. The
  Bedrock adapter has no automated tests.
- **OpenAI:** uses the Responses API with `store=False`. The conversation
  stays in the Claude message format in Workflow state, and
  [`llm_openai.py`](src/always_on_agents/llm_openai.py) translates each
  request and reply. Encrypted reasoning items are carried in the
  conversation, so the model keeps its reasoning across tool calls. There is
  no refusal fallback: a refusal fails the turn without a retry, as it does
  on Claude when every fallback declines.

Because the format in Workflow state doesn't change, you can switch provider
with sessions still open. Each adapter skips the blocks only the other
provider can read.

### Temporal Cloud

The worker, CLI, and web server use Temporal's standard environment
configuration. Set `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, and
`TEMPORAL_API_KEY`, or use a TOML profile. Use a namespace with Standalone
Activities available for the briefing and timer examples.

## Article to code

For a concrete starting point in an existing codebase, see
[Use a pattern in your project](docs/use-a-pattern.md).

| Article section | Pattern | Code |
|---|---|---|
| Schedule work and delivery independently | Two Schedules: hourly portfolio checks and a daily report in the user's time zone. Both skip overlapping runs, with separate catch-up windows. | `set_portfolio_schedules` in [`scheduling.py`](src/always_on_agents/scheduling.py) |
| Deliver results when they matter | Save findings first. Urgent alerts start independent delivery Workflows; routine findings wait for a report. Reports use a fixed batch and label alerts that were already delivered. A late alert is suppressed if a report covered it. | [`workflows/portfolio.py`](src/always_on_agents/workflows/portfolio.py), [`activities/portfolio.py`](src/always_on_agents/activities/portfolio.py), `AppStore.deliver_portfolio` |
| Submit work the same way, now or later | A Standalone Activity with a start delay. Now and later share one path, with no timer table or due-work poller. | [`scheduling.py`](src/always_on_agents/scheduling.py) `schedule_briefing`, [`activities/agent.py`](src/always_on_agents/activities/agent.py) `run_briefing_turn` |
| | List or cancel a one-off reminder. The delayed Activity signals the session when due. Only a pending timer can start a turn. | `SessionWorkflow._set_timer`, `_cancel_timer`, `AgentActivities.wake_session` |
| | A recurring Schedule that starts a Workflow per run. Delivery is its own Activity with its own retries. The assistant sets, moves, and cancels it from chat. | `set_weekly_briefing_schedule`, tools `set_weekly_briefing` / `get_weekly_briefing` / `cancel_weekly_briefing`, [`workflows/briefing.py`](src/always_on_agents/workflows/briefing.py) `BriefingTurnWorkflow` |
| Choose how much work a retry will repeat | **Coarse:** one Activity wraps a whole turn, and the agent runtime keeps its own loop. | `run_briefing_turn` + [`agent/runtime.py`](src/always_on_agents/agent/runtime.py) |
| | **Fine-grained:** Workflow code runs the loop, and every model and tool call is an Activity. | [`workflows/agent_loop.py`](src/always_on_agents/workflows/agent_loop.py) `WorkflowAgentLoop` |
| | A briefing collects research in the current turn. Chat delegates the same work and resumes when the helper signals its job ID. | [`ResearchWorkflow`](src/always_on_agents/workflows/briefing.py), [`SessionWorkflow.research_ready`](src/always_on_agents/workflows/session.py), [research tools](src/always_on_agents/agent/tools.py) |
| | Separate task queues for interactive, scheduled, and background work. | [`config.py`](src/always_on_agents/config.py), [`worker.py`](src/always_on_agents/worker.py) |
| Manage the workspace between turns | A hot-pool controller: ready VMs, claims, health checks, orphan cleanup, rate-limited creation, Continue-As-New. | [`workflows/workspace.py`](src/always_on_agents/workflows/workspace.py) `WorkspacePoolWorkflow` |
| | Portfolio checks claim a workspace exclusively, restore earlier files, run analysis code, save input/calculation/finding files, snapshot, then release. A second check for the same user retries its claim without holding up another workspace. | `PortfolioCheckWorkflow`, `PortfolioActivities.prepare_portfolio_check` |
| | Save-and-release: wait until idle, save files, record it, then release the VM. Restore when work returns. | `WorkspaceLeaseWorkflow` |
| Update memory after the conversation ends | Batch by count or time. Preparation saves a proposal under a stable batch id; publication commits it with its coverage in one transaction. | [`workflows/memory.py`](src/always_on_agents/workflows/memory.py), [`activities/memory.py`](src/always_on_agents/activities/memory.py), [`store.py`](src/always_on_agents/store.py) `publish_batch` |
| | A fixed Workflow ID per user with the Fail conflict policy, plus a nightly Schedule with Skip overlap. | [`app.py`](src/always_on_agents/app.py) `consolidate_now`, `ensure_nightly_memory_schedule` |
| Define retries and cleanup alongside the work | A portfolio check saves files and releases its workspace even if analysis fails. Memory publication asks an operator and waits after retries run out. Approval deadlines expire and trigger cleanup. | `PortfolioCheckWorkflow.run`, `MemoryConsolidationWorkflow._publish`, `SessionWorkflow._approval_gate` |
| Keep approvals with the session | One Workflow per session. Accepting a message is separate from finishing it; messages start, join, or queue. Approval is tied to exact parameters and rechecked when the action runs. Clients reconnect by event offset. Chat can start checks, manage portfolio schedules, collect reports, and feed memory. | [`workflows/session.py`](src/always_on_agents/workflows/session.py), [`agent/tools.py`](src/always_on_agents/agent/tools.py) |
| Start small and test recovery | Fault injection, an operation log, recovery drills, and tests. | [Recovery drills](#recovery-drills), [`tests/`](tests) |

The session Workflow is a small, self-contained version of the patterns in the
experimental [Temporal Agent Kit](https://github.com/temporal-community/temporal-agent-kit).
It does not depend on the Kit.

## Architecture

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

The session runs one turn at a time. Suppose you ask about competitor pricing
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
  scheduling.py        schedule_briefing (Standalone Activity + start delay), Schedules
  app.py               application entry points: record feedback, open workspace, session calls
  worker.py            one worker process for the interactive, scheduled, and background queues
  cli.py               `agent` command for demos and drills
  domain.py            dataclasses passed between clients, Workflows, and Activities
  llm.py               model clients: Claude (Claude API or Bedrock), Temporal-friendly error handling
  llm_openai.py        OpenAI models (Responses API), translated to and from the Claude message format
  store.py             the application's own systems, simulated: SQLite memory store, reports,
                       outbox, fake VM provider and snapshots, operation log, fault injection
  agent/               prompts and tools, the in-process agent loop, message helpers
  activities/          portfolio, agent, research, memory, workspace Activities, plus heartbeats
  workflows/           portfolio check/report/delivery, briefing/research, memory, workspace, session
  web/                 FastAPI server and a no-build HTML/JS frontend (`agent-web`)
tests/                 tests against a local dev server
AGENTS.md              rules for coding agents and the commands that check a change (CLAUDE.md imports it)
llms.txt               an index of the patterns, for LLM retrieval
```

## Reading the code

The code carries two sets of comments, written for different readers.

- **For people:** module docstrings teach each pattern: the problem, how
  Temporal solves it, what to notice in the code, and which drill shows it
  happening. Short inline comments explain the reason behind a decision. A
  good reading order is `workflows/portfolio.py`, `scheduling.py`, `workflows/agent_loop.py`,
  `workflows/memory.py`, `workflows/session.py`, then `workflows/workspace.py`.
- **For coding agents:** [`AGENTS.md`](AGENTS.md) holds the repo-wide rules
  and the test and lint commands. Inline, a comment starting
  `agent(invariant)`, `agent(trade-off)`, or `agent(constraint)` marks a rule
  that an edit could break without a nearby test failing: an ordering that
  prevents lost work, an ID that makes a retry safe, a string another file
  matches. These notes are deliberately few, and never repeat what the code
  already says. `grep -rn "agent(" src tests` lists them.
  [`llms.txt`](llms.txt) indexes the patterns for retrieval.

## Recovery drills

The article ends with a checklist: restart the worker before a wake-up,
interrupt a turn after an expensive call, disconnect while approval is
pending, then check what woke, what repeated, and what reached the outside
world. Drills that run a turn or analyze a portfolio make real model calls
through the configured provider.

Two tools make the results visible:

- `uv run agent fault POINT [COUNT] [--mode error|crash]` makes the next COUNT
  calls at a fault point fail (a retryable error) or kill the worker process
  on the spot. The points are `model_call`, `after_model_call`,
  `write_report`, `save_finding`, `deliver`, `after_delivery`, `publish_memory`,
  `provision_vm`, and `snapshot_workspace`.
- `uv run agent ops [--op OP] [--key PREFIX]` is the operation log: every
  model call, tool call, delivery, and provider call, with its attempt number.

### Portfolio: make delivery fail after analysis finishes

With no other demos running, use a fresh user so earlier notification IDs and
remembered thresholds do not affect the result:

```bash
uv run agent portfolio feed portfolio-demo --scenario urgent
uv run agent fault deliver 3
uv run agent portfolio check portfolio-demo --id portfolio-check-demo-outage --wait
uv run agent ops --op portfolio:model --key portfolio-check-demo-outage
uv run agent ops --op portfolio:delivery_attempt
```

If the model marks the finding urgent, the check completes while the separate
delivery Workflow backs off. Stop and restart the worker during that wait.
The delivery resumes; `portfolio:model` still has one completed inference
attempt, and the outbox gets one alert. The ordinary caveat still applies:
a crash before Temporal records the model Activity's completion can repeat it.

```bash
uv run agent portfolio report portfolio-demo --id portfolio-report-demo-morning --wait
uv run agent outbox portfolio-demo
```

The report labels the delivered alert **Already alerted**. If the morning
report is delivered first instead, it covers the finding and a late alert is
suppressed. Rechecking the same synthetic feed event shares the alert's
notification ID. Change the input snapshot to simulate a new market event.

For the storage boundary, inject `agent fault save_finding 2` before a new
check: only the write retries, using the recorded model response. For the
delivery boundary after an external effect, inject `agent fault after_delivery
1`: the outbox commits, the Activity fails before returning, and its retry
finds the existing message ID. Clear remaining faults with `agent fault --clear`.

The check's workspace contains its input, calculated changes, and finding.
Its snapshot completes before release; a subsequent check restores those
files. A model failure also runs the snapshot-and-release cleanup. The warm
pool deliberately keeps ready capacity; releasing a workspace does not imply
that every VM is destroyed.

### 1. Restart the worker before a scheduled wake-up

```bash
uv run agent schedule alice --in 60s --due monday
```

Stop the worker (Ctrl-C) and wait past the minute. Then check the job:

```bash
uv run agent job briefing-alice-monday
```

It shows `RUNNING (SCHEDULED)`: Temporal kept the job through the wait. Start
the worker again and wait for the result. On a healthy run the job completes
at attempt 1, even though the worker was down at the due time.

```bash
uv run agent job briefing-alice-monday --wait
```

### 2. Interrupt a turn after an expensive model call

```bash
uv run agent fault after_model_call 1 --mode crash
```

```bash
uv run agent turn bob --id turn-bob-1
```

The worker dies right after the first model call finishes, before Temporal
records the result. Restart the worker. About 30 seconds later, when the
heartbeat timeout notices the dead worker, the turn resumes and finishes. Then
look at the log:

```bash
uv run agent ops --key turn-bob-1
```

Only `turn-bob-1#0` appears twice (attempt 1 and attempt 2), because its
result was never recorded. Every later model call, tool call, and the delivery
ran once.

### 3. Coarse vs. fine-grained: what a retry repeats

```bash
uv run agent fault write_report 1
```

```bash
uv run agent schedule carol --due coarse
```

The coarse Standalone Activity retries the whole turn, 10 seconds later.
`agent ops --key briefing-carol-coarse` shows every model call from the first
attempt again under attempt 2. Now the same failure against the Workflow loop:

```bash
uv run agent fault write_report 1
```

```bash
uv run agent turn carol --id turn-carol-fine
```

`agent ops --key turn-carol-fine` shows each model call once and two
`write_report` attempts. In both cases, `agent outbox carol` shows each
briefing delivered once.

### 4. The memory database is down during publication

```bash
uv run agent fault publish_memory 3
```

```bash
uv run agent feedback dana "Lead with the decisions that need my attention." --batch-size 1
```

Then check the result:

```bash
uv run agent ops --op memory:publish_attempt
```

```bash
uv run agent memory dana
```

You'll see four publication attempts but only one memory `model_call`:
publication retried from the saved proposal. To see the escalation path, set
`agent fault publish_memory 100` instead. After eight attempts (about 90
seconds), `agent alerts` shows an operator alert and `agent memory dana` shows
`waiting_for_operator`. Later sessions keep reading the previous revision.
Clear the fault (`agent fault --clear`) and run
`agent retry-publication dana`; the saved proposal publishes without another
model call.

While one consolidation is running, `agent consolidate dana` is rejected by the
Fail conflict policy.

### 5. Disconnect while approval is pending, then reconnect

A report has to exist first, so run `agent turn erin` once.

```bash
uv run agent session start s1 erin
```

```bash
uv run agent session send s1 "Please share my report with frank@example.com"
```

```bash
uv run agent session follow s1
```

`follow` prints `approval_requested` with the exact parameters and a digest.
Press Ctrl-C to disconnect, and restart the worker too if you like. Then
reconnect from the last event you saw and approve:

```bash
uv run agent session follow s1 --since 4 --once
```

```bash
uv run agent session approve s1
```

The assistant replies that the report was shared, and `agent outbox erin`
shows exactly one `share:` message. Approving again reports no pending
approvals. The approval includes the report's exact content, not only its
recipient. Editing that report or creating a newer one while approval waits
cannot change the approved share. The tool rechecks the digest and the deadline
when it runs. Shares are recorded in the local delivery ledger; no email is sent. With
`--approval-timeout 30s` on `session start`, the approval expires, cleanup
sends a "nothing was sent" notice, and the agent tells the user.

While a turn is running, `session send` reports `joined` (in auto mode) or
`queued` (with `--mode queue`). Accepting a message is separate from finishing
it. Messages are recorded for memory in the order the session accepts them,
including a correction sent while approval is pending. Retries preserve that
order and record each client message ID once. Start a new session with a new ID
after closing one; completed session IDs are rejected while Temporal retains
their history, so turn and approval IDs cannot reset within that retention window.

### 6. Workspace pool and save-and-release

```bash
uv run agent pool start --target 2 --tick 5
```

```bash
uv run agent workspace open ws1 --idle 20s
```

```bash
uv run agent workspace write ws1 notes.md "draft: decisions first"
```

After 20 idle seconds, `agent workspace status ws1` shows `released`.
`agent ops --op workspace:snapshot` shows that the save was recorded before the
VM went back to the pool. Open `ws1` again, and `agent ops --op
workspace:restore` shows the files restored from that snapshot.

The pool answers each claim Update immediately. When the workspace or pool is
busy, Temporal retries the caller's claim Activity. The pool can serve other
workspaces and Continue-As-New while those callers wait. Older callers retain
the original handler for replay compatibility.

File edits go through an Update on the lease. The lease drains accepted writes
before snapshotting on idle, finish, or graceful cancellation. It rejects new
edits once saving starts. Each allocation uses the owner's Workflow Run ID, so
a late write, release, or cleanup from an earlier run cannot affect a successor.
The web view checks the same Run ID before reading live files and labels
previews of longer files.

To exercise cleanup:

- `agent vm leak` creates a VM the pool never recorded. The controller
  destroys it on its next tick.
- `agent vm break <vm_id>` makes a ready VM fail its next health check. The
  controller replaces it.
- `temporal workflow terminate -w workspace-ws1` stops the lease immediately.
  The pool detects the orphan and attempts to preserve its files before reuse.
  Use graceful cancellation when you need the lease to run its own cleanup.

## Design notes

**What makes each external effect safe to repeat.** Temporal can run an
Activity more than once, so every side effect carries a key:

| Effect | Key |
|---|---|
| Report write | turn id (the Workflow ID or Standalone Activity ID) |
| Briefing delivery | `{turn_id}:delivery` |
| Portfolio check | a stable caller-supplied Workflow ID; reuse returns the existing run |
| Urgent portfolio alert | user plus a hash of the feed snapshot; repeated checks share one notification ID |
| Morning report | a fixed batch of saved check IDs, pinned under the report Workflow ID; coverage commits with delivery |
| Portfolio delivery | independent child Workflow with `ABANDON` parent-close policy; the local provider commits message ID and coverage in one transaction |
| Sharing a report | the approval ID. A retry can confirm a previously recorded share after the deadline. A new share requires an unexpired approval. |
| Chat send and source interaction | The client reuses its message ID on retry. Exact retries share an Update ID. The session rejects changed text or delivery mode for a retained message ID. The source record is keyed by session and message ID. |
| Research job | `research-{turn_id}-{tool_use_id}`. A replayed tool submission returns that job, including once it has ended. |
| Session wake-up | Each timer ID names a delayed Activity. Cancellation checks the job's outcome before confirming. A late or repeated signal cannot recreate a removed timer. |
| VM creation | a request id generated by the pool; the provider deduplicates on it |
| Workspace ownership | the owner Workflow Run ID fences file operations and cleanup through the local provider |
| Workspace save | a stable snapshot ID for the owner run |
| Workspace file edit | lease Run ID plus Update ID. Accepted edits finish before snapshot and release. |
| Memory batch | `{workflow_id}/{run_id}/batch-{n}`: a retry reloads the same snapshot and saved proposal |
| Memory publication | one transaction that also checks the base revision. Publishing twice returns the first result; a stale batch is never published. |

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
specific histories; they do not prove compatibility with every older run.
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

**Cost.** A scheduled wake-up as a Standalone Activity is one billable Action
on Temporal Cloud, before retries. A Workflow that only starts one Activity is
two. A Schedule firing costs three Actions before its Activities. The portfolio
example uses Workflows for its multiple recovery boundaries, so the one-Action
Standalone Activity claim does not describe the whole check or delivery path.

**What's simulated.** `store.py` stands in for the application's database,
compute provider, and object storage. Temporal coordinates those operations;
the application still makes the provider calls. A waiting Workflow does not
suspend a VM or stop its charges. Pool size, idle timeout, and snapshot policy
are application decisions.

The portfolio feed is synthetic unless replaced with an imported snapshot.
The calculations run as Activity code against a local folder representing the
leased VM; this does not launch a remote VM or execute generated code. The
model is real and receives the pinned input, calculated changes, current memory,
recent findings, and recently delivered messages. There is no trading tool.

The outbox is the local email provider and delivery ledger. A production adapter
must honor the message ID at the destination as well: a database row alone
cannot make a remote send exactly once. Pinning a report does not mark findings
covered: if it is cancelled before handoff, later reports can still include them.
Overlapping report batches skip findings another report has already delivered.
Temporal's duplicate-ID protection is bounded by history retention;
the application ledger supplies persistent delivery deduplication here.

## Tests

```bash
uv run pytest
```

The suite starts an isolated Temporal dev server using the installed CLI or
the SDK's download. Tests use [a deterministic model fixture](tests/fake_model.py)
and mock HTTP transports for the Claude and OpenAI clients. Running the tests
requires no model credentials.

- Scheduling tests cover delays, duplicate submissions, and Worker restarts.
- Recovery tests compare whole-turn retries with per-Activity retries and
  check that saved analysis and memory proposals survive provider failures.
- Workspace tests cover exclusive leases, cancellation, and save-before-release.
- Session tests cover bound approvals, reconnection, and Continue-As-New.
- [Historical fixtures](tests/histories/README.md) exercise replay against
  earlier Workflow definitions.

## License

This reference implementation is available under the [MIT License](LICENSE).
