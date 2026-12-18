# An always-on personal agent with Temporal

Maya needs a vendor recommendation. The cheaper bid leaves Saturday uncovered. Team chat says the cutover has to happen on Saturday. Then a revised quote arrives and the meeting moves up.

Close the tab. When you come back, the same conversation should tell you what changed, which bid now fits, and what needs your approval. A routine update about team photos belongs in **Activity**.

[Run a recovery test](#quickstart) · [Try the assistant](#try-the-assistant) · [Bring your agent](docs/use-a-pattern.md) · [Route models](#route-models-by-task) · [Connect Slack](docs/slack.md) · [Design and scope](docs/spec.md)

![A revised quote changes the recommendation. The meeting moves earlier and the team update stays in Activity.](docs/images/conversation.png)

*Browser walkthrough with synthetic events and the test model. [See the initial screen](docs/images/assistant.png).*

## Quickstart

From this checkout, use Python 3.12 or later and [uv](https://docs.astral.sh/uv/). Run this first. It needs no model key.

```bash
uv run --locked pytest -q -s tests/test_personal_assistant.py::test_while_away
```

The test starts a local Temporal server, stops the workers, submits a calendar change twice and adds a routine chat message. Replacement workers process two new events. The test drops a save acknowledgement, approves the same draft twice, checks for one local delivery and replays the Workflow history. Only the model is a test double. Install the [Temporal CLI](https://docs.temporal.io/cli) if the SDK cannot download the dev server.

## Try the assistant

The interactive app calls a real model. Use synthetic inputs. Model calls can incur charges, and Temporal records Activity inputs and outputs. Email goes to a local outbox. The optional Slack bridge sends real DMs when configured.

1. Install the Temporal CLI and run `uv sync --locked` in this checkout.
2. Give the worker access to a model. For Claude, set `ANTHROPIC_API_KEY` or use `ant auth login`. For OpenAI, set `AGENT_MODEL_PROVIDER=openai` and `OPENAI_API_KEY`. The worker checks access on startup. See [model settings, local Ollama and Bedrock](docs/reference.md#model-providers) for alternatives and model ID overrides.
3. Run one command per terminal from the same directory. Keep the local database and Temporal history together across restarts.

```bash
# Terminal 1
mkdir -p .data
temporal server start-dev --db-filename .data/temporal.db
```

```bash
# Terminal 2
uv run agent-worker
```

```bash
# Terminal 3
uv run agent-web
```

Open [the assistant](http://127.0.0.1:8000/). The user selector has no sign-in. Keep the app on localhost.

### One conversation, three ways to try it

1. **See what it notices.** Choose **Connect sample apps** → **Start morning briefing**. The first review starts immediately. Open **Connected samples** to read the original evidence. Under **Sample events**, send the revised quote from Inbox, the moved meeting from Calendar and the routine update from Chat. Close the page and come back. A good answer explains why Juniper at $40,000 with weekend coverage changes the decision. Expand an Activity entry to compare the input with the answer. Model responses can vary.
2. **Give it a goal.** Say “Keep the vendor decision on track. Check back in one minute.” Verify the time in **Goals**. Ask “Compare the two bids in the background and cite the evidence.” While the helper works, ask “What time is the decision due?” Both answers return here. Try a flight change or write a custom event to start a different task.
3. **Change its authority.** Ask “Always allow email to maya@example.com” and confirm the exact rule. Ask for a draft, then say “Send the draft to maya@example.com”. With one eligible draft, the assistant can put the saved text in **Local outbox**. Check the receipt. Change the rule to “Always block email to maya@example.com” and confirm it. Incoming mail and channel posts can never authorize delivery.

Use **Morning briefing** to change the time or disconnect the samples. Use **Goals** to pause a follow-up. The original portfolio, memory, workspace, briefing and streaming session demos are under **Examples**. Those have their own state and controls.

## Route models by task

Start with one model. When the assistant delegates a comparison, you can give the helper a larger model for its draft and verification. The original model still handles the conversation and presents the result.

For a local example, first check that `ollama list` shows both models below. Use the names installed on your machine. Put these lines in `.env` next to this README, then restart the worker and web app.

```dotenv
AGENT_MODEL_PROVIDER=ollama
AGENT_OLLAMA_MODEL=gemma4:e2b
AGENT_ROUTE_RESEARCH=ollama/gemma4:26b,ollama/gemma4:e2b
```

Open **Models** to see the settings. Ask “Compare the bids in the background and cite both prices.” Open **Research details** under the reply for the full result and the model used at each step. You can also expand any recent turn in **Activity**. The second model on the research line is an optional backup for temporary provider failures.

The [routing guide](docs/reference.md#model-routing) covers all six tasks, provider boundaries and a recovery test that needs no model key. If you bring an existing agent, [choose which calls to route](docs/use-a-pattern.md#route-calls-from-your-agent).

## What wakes a conversation

A provider event, an owner message, a helper result or a due time can all start work. The browser can be closed. A waiting conversation occupies no worker thread or workspace.

| Layer | What happens | Read first |
| --- | --- | --- |
| Automations | Persist an event once, wake the owner's Workflow, or wait until the next due time. Reload the current routine before doing work. | [Event intake](src/always_on_agents/assistant.py) and [inbox and timers](src/always_on_agents/inbox.py) |
| Agent | Work through the inbox one turn at a time. Let the agent propose a reply, a goal, a draft or an investigation. Check permissions when saving. | [Conversation Workflow](src/always_on_agents/workflows/assistant.py) and [turn contract](src/always_on_agents/agent/personal.py) |
| Compute | A research helper borrows a workspace to save its sources and answer, snapshots it, then releases it. Local directories stand in for VMs and object storage. | [Helper](src/always_on_agents/workflows/assistant_research.py) and [pool and leases](src/always_on_agents/workflows/workspace.py) |

Start with [one Activity around your existing agent](docs/use-a-pattern.md). An interrupted turn can run again. If losing a completed model or tool call is expensive, [record those steps separately](docs/use-a-pattern.md#choose-what-a-retry-repeats). The research helper uses that second approach. The extra steps add scheduling, serialization and history costs.

## Recovery drills

**Stop the worker through a deadline.** After you see the follow-up time in Goals, stop only the worker. Wait past the due time. Restart it with `uv run agent-worker`. Look for one follow-up in Activity. Open **Temporal** to inspect the timer in `assistant-alice`. Then repeat with a goal you pause before it comes due.

**Hold the helper back.** Stop the all-queue worker and start `uv run agent-worker --queue agent-interactive --queue agent-scheduled`. Request background research. Send another question. In a separate terminal, run `uv run agent-worker --queue agent-background`. The result should come back without another prompt. Stop the split workers before returning to the normal startup commands.

**Test the boundaries.** Run `uv run --locked --extra slack pytest -q`. The [research tests](tests/test_assistant_research.py) lose a return acknowledgement and fail a snapshot. The [permission tests](tests/test_personal_assistant.py) challenge stale approvals and changed drafts. [Slack tests](tests/test_slack_bot.py) exercise the SDK without posting messages.

## Design notes

An event is unique by owner and source event ID. A stable hash of that pair identifies the agent turn, its helper and the local delivery. The browser approves a digest of the exact proposal. The database commits the outcome and local write together. A real destination must support its own idempotency key or reconciliation. [Integration limits and instructions](docs/use-a-pattern.md#connect-real-tools) cover that boundary.

## Article to code

The [original article map](docs/reference.md#article-to-code) and [detailed drills](docs/reference.md#recovery-drills) cover independent delivery, whole-turn and per-call retries, schedules, memory, approvals and workspace recovery. The [design brief](docs/spec.md) explains the product references and which choices are specific to this example.

[MIT license](LICENSE)
