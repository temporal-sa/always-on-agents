# An always-on personal agent with Temporal

Give an existing agent a durable inbox. Each owner has one Temporal Workflow that wakes for a message, a deadline or a research result. Close the browser and the assistant keeps working. Restart a worker and it picks up pending work.

[Run a recovery test](#quickstart) · [Try the assistant](#try-the-assistant) · [Read the architecture](#what-wakes-a-conversation) · [Bring your agent](docs/use-a-pattern.md) · [Route models](#route-models-by-task) · [Connect Slack](docs/slack.md)

**What happens when a teammate takes over?** In [the Solutions Architect example](docs/solutions-architect.md), an evaluation stays with the customer workload through an SA handoff. Try a missed deadline, inspect a private follow-up and measure which tool calls repeat after a failure.

## Quickstart

From the repository root, use Python 3.12 or later and [uv](https://docs.astral.sh/uv/). Run this check without a model key.

```bash
uv run --locked pytest -q -s tests/test_personal_assistant.py::test_while_away
```

The [test](tests/test_personal_assistant.py) starts an isolated Temporal server, sets a goal and stops the workers. While they are offline, Temporal records three Signals. Two describe the same calendar change. A replacement worker surfaces that change once and keeps a routine update quiet. Approve the same draft twice and you get **one local message**. The test finishes by replaying the Workflow history.

The test supplies the model responses. If the SDK cannot download the dev server, install the [Temporal CLI](https://docs.temporal.io/cli) and retry.

## Try the assistant

Install the Temporal CLI. On a fresh checkout, run this once and enter your [Anthropic](https://platform.claude.com/keys/api-keys) or [OpenAI](https://platform.openai.com/api-keys) API key at the hidden prompts. Press Enter to skip a provider.

```bash
bash scripts/run-local.sh --setup
```

Setup saves the keys in a private, Git-ignored `.env` file and starts the assistant. One key selects that provider for all tasks. **With both keys, Claude runs first.** After a temporary failure, Temporal can retry that step on OpenAI with the same inputs. Both providers can receive data and incur charges. To keep inputs with one provider, supply only that key or set `AGENT_MODEL_PROVIDER`.

If you already have a `.env`, edit it directly. Set `ANTHROPIC_API_KEY`, `OPENAI_API_KEY` or both. Shell variables take precedence. For later starts, existing environment variables or an `ant auth login` profile, run the launcher without setup.

```bash
bash scripts/run-local.sh
```

For [Ollama or Amazon Bedrock](docs/reference.md#model-providers), use [.env.example](.env.example) as a template and set the provider in `.env`. Existing provider and task routes keep their behavior.

The [launcher](scripts/run-local.sh) starts a local Temporal server, worker and web app. When you see `worker polling` and `Uvicorn running`, open [the assistant](http://127.0.0.1:8000/) and [Temporal UI](http://127.0.0.1:8233/). You can also [inspect history from the terminal](docs/reference.md#inspect-a-conversation-in-temporal). Press Ctrl-C to stop the processes. The next run reuses the data in `.data/`.
The launcher always uses a local Temporal server and the `default` namespace. To override the data directory or ports, export `AGENT_DATA_DIR`, `AGENT_WEB_PORT`, `AGENT_TEMPORAL_PORT` or `AGENT_TEMPORAL_UI_PORT` in your shell before launching. For [Temporal Cloud](docs/reference.md#temporal-cloud), run the worker and web app separately.

**Use synthetic inputs.** The web app has no sign-in. Keep it on localhost. Real models receive the inputs and can incur charges. Temporal records Activity inputs and outputs. Email stays in a local outbox. The optional [Slack bridge](docs/slack.md) sends real DMs.

### One conversation, three ways to try it

1. **See what changes the decision.** Choose **Connect sample apps** → **Start morning briefing**. Procurement needs a vendor for Saturday. Northstar includes weekend support at $42,000. Juniper initially offers weekdays only. From **Sample events**, send the revised quote from Inbox, the earlier meeting from Calendar and the team photos from Chat. Close the tab and come back. Look for Juniper’s new $40,000 weekend offer and the earlier deadline. The routine photo update belongs in **Activity**. Expand any entry to compare its source and reply.
2. **Give it a goal.** Say “Keep the vendor decision on track. Check back in 1 minute.” Verify the time in **Goals**. Ask “Compare the two bids in the background and cite the evidence.” While the helper works, ask “What time is the decision due?” Both answers return to the conversation.
3. **Change its authority.** Ask “Always allow email to maya@example.com” and confirm the exact rule. Request a draft and say “Send the draft to maya@example.com”. With one eligible draft, the assistant puts the saved text in **Local outbox**. Change the rule to “Always block email to maya@example.com” and confirm it. Incoming mail and channel posts cannot authorize delivery.

![The revised quote changes the recommendation and the team update stays in Activity.](docs/images/conversation.png)

*Sample walkthrough with synthetic events and a test model. Live responses vary. [See the initial screen](docs/images/assistant.png).*

Use **Morning briefing** to change the time or disconnect the samples. Use **Goals** to pause follow-ups. While the assistant is answering your message, choose **Stop** to discard that turn and send a correction. A provider may still finish a call it has already received.

### From inbox to follow-up

Open **Today** after connecting the sample apps. Try these three paths with the same owner.

1. Search for Maya, open **Weekend support for the cutover** and choose **Draft reply**. Edit the proposal and approve the revised text. Check the local outbox. Read and archive changes also stay local.
2. Open **Fernbridge · Support agent** and choose **Prepare meeting**. Check the brief against the invitation. **Add task** links the next step to the meeting. Give it a reminder, close the tab and come back after it fires. Use **Goals** to reschedule, pause or complete it.
3. Choose **SA follow-up** on the task. Write the note you want the covering SA to see. Only the reviewed note goes into the [account conversation](docs/solutions-architect.md#bring-a-meeting-action-into-accounts). Check the proposed actions against Opine before changing a commitment.

To try [read-only Gmail and Google Calendar sync](docs/google.md), start with a fresh owner and a Google test account. The optional connector reads inbox excerpts and the next seven days of meetings. It can wake the assistant while the browser is closed. It cannot send email, book time or change Google data. The app shows three possible 30-minute slots during weekday working hours when the calendar has enough information.

## What wakes a conversation

**Temporal is the inbox.** A calendar change goes straight to `assistant-{owner}`. The Workflow can receive it while every worker is offline. When a worker returns, it replays the conversation, runs one turn and publishes the answer. The browser can reconnect at any point.

| Layer | Follow one event through the code |
| --- | --- |
| Automations | [Signal a message or submit an Update](src/always_on_agents/assistant.py). A durable timer waits for the next brief, goal check or approval deadline. Changing a routine wakes the Workflow to recalculate the wait. |
| Agent | The [conversation Workflow](src/always_on_agents/workflows/assistant.py) runs [one agent turn](src/always_on_agents/activities/assistant.py) at a time. [Application policy](src/always_on_agents/agent/assistant_state.py) checks the proposal against the current goals, permissions and exact draft. A separate Activity publishes the result. |
| Compute | A [research helper](src/always_on_agents/workflows/assistant_research.py) records evidence, drafting and verification separately. It borrows a [workspace](src/always_on_agents/workflows/workspace.py) to save the files, takes a snapshot, releases it and signals the conversation. Local directories simulate VMs and object storage. |

The browser queries the Workflow for pending work and joins it to the [completed transcript](src/always_on_agents/transcript.py). SQLite stands in for application storage, including the transcript, local delivery receipts, memory and workspace records. The Temporal dev server keeps its own history in `temporal.db`. Keep both across restarts. [Upgrading an existing checkout](docs/reference.md#upgrade-an-existing-assistant) explains how old conversations move over.

**Bring your agent.** Start with [one Activity around your existing function](docs/use-a-pattern.md). A failure inside the turn can repeat the entire call. For expensive work, [record model and tool calls separately](docs/use-a-pattern.md#choose-what-a-retry-repeats). Those extra steps cost more to schedule and store, but you can reuse completed results after a failure.

## Route models by task

Start with one model. To give research a larger model, choose two installed models from `ollama list`. For example, put these settings in `.env` and restart the app and worker.

```dotenv
AGENT_MODEL_PROVIDER=ollama
AGENT_OLLAMA_MODEL=gemma4:e2b
AGENT_ROUTE_RESEARCH=ollama/gemma4:26b,ollama/gemma4:e2b
```

The larger model drafts and verifies the comparison. The smaller one handles conversation and can take over a failed research step on a Temporal retry. Open **Models** to see configured routes and **Research details** under a completed result to see which model answered each step. Follow **Inspect this research in Temporal** to open the helper’s history.

The [routing guide](docs/reference.md#model-routing) covers all six tasks, which providers receive the inputs and how to test recovery. An existing agent can [choose which calls to route](docs/use-a-pattern.md#route-calls-from-your-agent).

## Recovery drills

Stop the launcher so you can restart a worker on its own. Open three terminals in the repository root. In each, set the same local connection and data directory. The defaults below match the launcher. Adjust them if you used different ports or a different directory.

```bash
export TEMPORAL_ADDRESS=127.0.0.1:7233 TEMPORAL_NAMESPACE=default
export TEMPORAL_PROFILE= TEMPORAL_TLS=false TEMPORAL_API_KEY=
export TEMPORAL_UI_URL=http://127.0.0.1:8233 AGENT_DATA_DIR=.data AGENT_WEB_PORT=8000
```

Run one block per terminal. For Bedrock, add `--extra bedrock` after `--locked` for the worker.

```bash
# Terminal 1
mkdir -p "$AGENT_DATA_DIR"
temporal server start-dev --ip 127.0.0.1 --port "${TEMPORAL_ADDRESS##*:}" --ui-port "${TEMPORAL_UI_URL##*:}" \
  --db-filename "$AGENT_DATA_DIR/temporal.db"
```

```bash
# Terminal 2
uv run --locked agent-worker
```

```bash
# Terminal 3
uv run --locked agent-web
```

**Miss a deadline.** After you see a follow-up time in Goals, stop only the worker. Wait past the due time and restart it. Look for one follow-up in Activity and inspect the timer in `assistant-alice` in Temporal UI. Repeat with a goal you pause before it comes due.

**Hold the helper back.** Replace the worker with `uv run --locked agent-worker --queue agent-interactive --queue agent-scheduled`. Request background research, then send another question. In a separate terminal, run `uv run --locked agent-worker --queue agent-background`. The result should arrive without another prompt. Stop both workers, the web app and the dev server before restarting the launcher.

**Run the suite.** Use `uv run --locked --extra slack pytest -q`. The [research tests](tests/test_assistant_research.py) lose a return acknowledgement and fail a snapshot. The [permission tests](tests/test_assistant_state.py) challenge stale approvals and changed drafts. [Slack tests](tests/test_slack_bot.py) exercise the SDK without posting messages.

## Design notes

An owner and source event ID identify one inbox entry. A stable hash of that pair identifies the turn, its helper and the local delivery. Each approval binds to the exact proposal. A real destination must support its own idempotency key or reconciliation. [Connect real tools](docs/use-a-pattern.md#connect-real-tools) explains how to implement that boundary.

## Article to code

The **Examples** menu and `uv run agent --help` lead to the separate labs for sessions, portfolio checks, briefings, memory and workspace recovery. See the [article map](docs/reference.md#article-to-code), [detailed recovery drills](docs/reference.md#recovery-drills) and [design brief](docs/spec.md).

[MIT license](LICENSE)
