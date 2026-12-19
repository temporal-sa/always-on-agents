# An always-on personal agent with Temporal

Give an existing agent a durable inbox. Each owner has one Temporal Workflow that wakes for a message, a deadline or a research result. Close the browser and the assistant keeps working. Restart a worker and it picks up pending work.

[Run a recovery test](#quickstart) · [Try the assistant](#try-the-assistant) · [Read the architecture](#what-wakes-a-conversation) · [Bring your agent](docs/use-a-pattern.md) · [Route models](#route-models-by-task) · [Connect Slack](docs/slack.md)

## Quickstart

From the repository root, use Python 3.12 or later and [uv](https://docs.astral.sh/uv/). Run this check without a model key.

```bash
uv run --locked pytest -q -s tests/test_personal_assistant.py::test_while_away
```

The [test](tests/test_personal_assistant.py) starts an isolated Temporal server and stops the workers. Three incoming events produce two new inbox entries because the calendar change arrived twice. A replacement worker surfaces the change and keeps a routine update quiet. Two approvals of the same draft produce **one local message**. The test finishes by replaying the Workflow history.

The test supplies the model responses. If the SDK cannot download the dev server, install the [Temporal CLI](https://docs.temporal.io/cli) and retry.

## Try the assistant

Install the Temporal CLI. Pick one model provider in a local `.env` next to this README, using [.env.example](.env.example) as a template. Shell variables take precedence.

| Provider | What to set |
| --- | --- |
| Claude (default) | Set `ANTHROPIC_API_KEY` or sign in with `ant auth login`. |
| OpenAI | Set `AGENT_MODEL_PROVIDER=openai` and `OPENAI_API_KEY`. |
| Ollama | Start Ollama. Set `AGENT_MODEL_PROVIDER=ollama` and `AGENT_OLLAMA_MODEL` to an installed model from `ollama list` that supports structured output. |
| Amazon Bedrock | Set `AGENT_MODEL_PROVIDER=bedrock` and [configure AWS credentials](docs/reference.md#model-providers). Add `--extra bedrock` to the launch command. |

```bash
bash scripts/run-local.sh
```

The [launcher](scripts/run-local.sh) starts a local Temporal server, worker and web app. When you see `worker polling` and `Uvicorn running`, open [the assistant](http://127.0.0.1:8000/) and [Temporal UI](http://127.0.0.1:8233/). You can also [inspect history from the terminal](docs/reference.md#inspect-a-conversation-in-temporal). Press Ctrl-C to stop the processes. The next run reuses the data in `.data/`.
The launcher always uses a local Temporal server and the `default` namespace. To override the data directory or ports, export `AGENT_DATA_DIR`, `AGENT_WEB_PORT`, `AGENT_TEMPORAL_PORT` or `AGENT_TEMPORAL_UI_PORT` in your shell before launching. For [Temporal Cloud](docs/reference.md#temporal-cloud), run the worker and web app separately.

**Use synthetic inputs.** The web app has no sign-in. Keep it on localhost. Real models receive the inputs and can incur charges. Temporal records Activity inputs and outputs. Email stays in a local outbox. The optional [Slack bridge](docs/slack.md) sends real DMs.

### One conversation, three ways to try it

1. **See what changes the decision.** Choose **Connect sample apps** → **Start morning briefing**. Procurement needs a vendor for Saturday. Northstar includes weekend support at $42,000. Juniper initially offers weekdays only. From **Sample events**, send the revised quote from Inbox, the earlier meeting from Calendar and the team photos from Chat. Close the tab and come back. Look for Juniper’s new $40,000 weekend offer and the earlier deadline. The routine photo update belongs in **Activity**. Expand any entry to compare its source and reply.
2. **Give it a goal.** Say “Keep the vendor decision on track. Check back in 1 minute.” Verify the time in **Goals**. Ask “Compare the two bids in the background and cite the evidence.” While the helper works, ask “What time is the decision due?” Both answers return to the conversation.
3. **Change its authority.** Ask “Always allow email to maya@example.com” and confirm the exact rule. Request a draft and say “Send the draft to maya@example.com”. With one eligible draft, the assistant puts the saved text in **Local outbox**. Change the rule to “Always block email to maya@example.com” and confirm it. Incoming mail and channel posts cannot authorize delivery.

![The revised quote changes the recommendation and the team update stays in Activity.](docs/images/conversation.png)

*Sample walkthrough with synthetic events and a test model. Live responses vary. [See the initial screen](docs/images/assistant.png).*

Use **Morning briefing** to change the time or disconnect the samples. Use **Goals** to pause follow-ups. To try your own scenario, send a custom event.

## What wakes a conversation

There are two places to look after a restart. SQLite stores the inbox, goals, permissions and delivery receipts. Temporal keeps the Workflow’s execution history, pending Activities and timers. Keep both databases together across restarts.

| Layer | Follow one event through the code |
| --- | --- |
| Automations | [Save the event and signal or start the Workflow](src/always_on_agents/assistant.py). The [inbox](src/always_on_agents/inbox.py) supplies the next event or due time. A timer wakes the Workflow to reread the current schedule. |
| Agent | The [conversation Workflow](src/always_on_agents/workflows/assistant.py) processes one turn at a time. An [Activity](src/always_on_agents/activities/assistant.py) runs the [agent function](src/always_on_agents/agent/personal.py). A separate save checks authority and records the outcome. |
| Compute | A [research helper](src/always_on_agents/workflows/assistant_research.py) records the evidence, draft and verification. It borrows a [workspace](src/always_on_agents/workflows/workspace.py) only to save the files, takes a snapshot and returns its answer through the inbox. Local directories simulate VMs and object storage. |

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

**Run the suite.** Use `uv run --locked --extra slack pytest -q`. The [research tests](tests/test_assistant_research.py) lose a return acknowledgement and fail a snapshot. The [permission tests](tests/test_personal_assistant.py) challenge stale approvals and changed drafts. [Slack tests](tests/test_slack_bot.py) exercise the SDK without posting messages.

## Design notes

An owner and source event ID identify one inbox entry. A stable hash of that pair identifies the turn, its helper and the local delivery. Each approval binds to the exact proposal. A real destination must support its own idempotency key or reconciliation. [Connect real tools](docs/use-a-pattern.md#connect-real-tools) explains how to implement that boundary.

## Article to code

The **Examples** menu and `uv run agent --help` lead to the separate labs for sessions, portfolio checks, briefings, memory and workspace recovery. See the [article map](docs/reference.md#article-to-code), [detailed recovery drills](docs/reference.md#recovery-drills) and [design brief](docs/spec.md).

[MIT license](LICENSE)
