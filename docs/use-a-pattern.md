# Give your existing agent a durable inbox

Start with one question your agent already answers. Submit it while the worker is stopped. Start the worker, retry the same submission and check that the conversation contains one answer. Then decide which parts of the turn are worth recording separately.

The [two adapters](../examples/connect_agent.py) accept an async function or an existing Temporal Workflow. Both start with owner questions only. The examples assume read-only tools and a text answer. If your agent performs writes, move those behind an authorization check and make retries safe before connecting real sources.

## 1. Keep your existing loop

Run these checks from the sample checkout. They use a real local Temporal server and require no provider keys.

```bash
uv run --locked pytest -q tests/test_personal_assistant.py -k 'external_agent_adapter or read_only_example'
```

In your Python 3.12+ project, run `uv add /path/to/always-on-agents` with the path to this checkout. Copy [connect_agent.py](../examples/connect_agent.py) beside your worker's entry point. Your existing `async def ask(prompt: str) -> str` keeps its SDK, model and tool loop. Before starting either process, export `AGENT_DATA_DIR` with the same absolute path in both shells. The snippet reads the environment at import time.

```python
from dataclasses import replace

from always_on_agents.assistant import assistant_view, assistant_worker, submit_event
from always_on_agents.config import Settings
from always_on_agents.worker import connect
from connect_agent import wrap_agent

settings = replace(Settings.from_env(), interactive_queue="my-assistant")

async def serve(ask):
    client = await connect()
    await assistant_worker(client, settings, wrap_agent(ask)).run()

async def accept_question(client, owner_id, message_id, text):
    return await submit_event(
        client, settings, owner_id,
        event_id=f"app:{message_id}", source="user", sender=owner_id, text=text,
    )
```

Call `await serve(ask)` in the worker process. From the authenticated request handler, call `await accept_question(client, "alex", "q-42", "What overlaps my flight?")`. Retry that same call to exercise deduplication. The first return value is `True`, the duplicate is `False`. Both wake the conversation. Acceptance means the event is queued. Read the latest result in a synchronous handler with `assistant_view(settings, "alex")["timeline"]` from [assistant.py](../src/always_on_agents/assistant.py). In an async handler, offload that SQLite read with `asyncio.to_thread`.

Use a stable Temporal namespace and the same absolute data directory in all processes. Use a fresh user ID when changing which queue owns a conversation. The Workflow ID is `assistant-{owner_id}`, independent of the queue. The compact worker only registers the conversation. To use the sample UI with this worker, set `AGENT_INTERACTIVE_QUEUE=my-assistant` in the web process. Keep the same absolute `AGENT_DATA_DIR` when starting `agent-web`. Skip the other examples unless you also run their workers.

## 2. Connect an agent that already runs on Temporal

Keep its existing Worker, task queue and data converter. Pass its typed entry point to [wrap_workflow](../examples/connect_agent.py). For a Workflow named `AgentWorkflow`, use this worker setup.

```python
from connect_agent import wrap_workflow

async def serve_existing(client, agent_client, AgentWorkflow):
    turn = wrap_workflow(agent_client, AgentWorkflow.run, "weather")
    await assistant_worker(client, settings, turn).run()
```

The adapter derives the existing Workflow's ID from the owner and event ID. If a retry finds that execution, it waits for the same result. Keep execution retention long enough to cover retries. A new submission needs its own event ID. This adapter waits for short tasks. If the agent can run longer than the five-minute Activity attempt or must leave chat available, use the helper pattern below.

In an independent weather-agent project we installed the wheel, copied this adapter and kept the agent loop and weather tool intact. The test copy needed one SDK compatibility change in a dynamic Activity, importing `Sequence` from `collections.abc`. Three submissions and a lost save acknowledgement produced one answer, two model calls and one tool execution. The model and weather HTTP responses were simulated.

## 3. Let the assistant act between messages

The small adapters ignore non-owner text. Use the full `context` in your callback to handle it. The [default agent](../src/always_on_agents/agent/personal.py) is a working example. Each call receives `user_id`, a stable `turn_id`, the current `event`, local time, recent exchanges, goals, rules, preferences and any connected sample data. Use the owner ID to scope retrieval. Preserve the distinction between owner requests and external evidence.

Return a dictionary. Only `reply` is required for a plain answer. Add fields for a specific capability when your agent is ready.

| Desired result | Example callback return value |
| --- | --- |
| Record a change without interrupting | `{"reply": "Team photos added.", "attention": "quiet"}` |
| Follow an owner's goal | `{"reply": "I’ll check before boarding.", "goal_action": "create", "goal_title": "Flight change", "next_step": "Check whether the review moved", "minutes": 30}` |
| Suggest an email for review | `{"reply": "Here’s a draft.", "action": "draft", "recipient": "jo@example.com", "body": "Can we move the review to 14:00?"}` |
| Propose a standing rule | `{"reply": "Please confirm.", "action": "rule", "recipient": "jo@example.com", "mode": "ask"}` |
| Delegate an investigation | `{"reply": "I’ll compare the options.", "research": "Which proposals include Saturday support?"}` |

The [save step](../src/always_on_agents/inbox.py) checks source, current permissions and goal identity. The browser confirms the exact recipient and scope. A draft or rule review expires after 24 hours. A confirmed allow rule only skips the click for a direct command such as “Send the draft to jo@example.com” with exactly one pending owner-requested draft for that address. The application uses its saved text. Ambiguous requests require review. Blocking an address invalidates older pending drafts.

For delegated research, use [build_workers](../src/always_on_agents/worker.py) with `run_turn=your_callback`, a configured model, an executor and `settings.all_queues`. The callback must also render events with `source="research"`. Start the helper only from an owner request. Its result comes back as a separate event. The compact worker alone has no research or workspace worker.

## Route calls from your agent

The adapters above keep your existing agent’s model selection. A custom
`run_turn` can continue to use its own SDK and delegate expensive work to the
built-in helper. In that case only the helper follows `AGENT_ROUTE_RESEARCH`.
The personal override applies to the built-in personal agent.

If your own loop accepts a model client, construct it once in the worker with
[build_model](../src/always_on_agents/llm.py). Call it inside an Activity.
The following function shows the boundary for a read-only research step.

```python
from always_on_agents.domain import ModelRequest
from always_on_agents.llm import build_model, verify_model_access
from always_on_agents.store import AppStore

async def make_research_step(settings):
    await verify_model_access(settings)
    model = build_model(settings, AppStore(settings.data_dir))

    async def draft(turn_id, question):
        return await model.complete(ModelRequest(
            purpose="research",
            system="Summarize the supplied evidence and cite your sources.",
            messages=[{"role": "user", "content": question}],
            log_key=f"{turn_id}/draft",
        ))

    return draft
```

Give each step a distinct key that stays the same across attempts. A verification
call would use `f"{turn_id}/verify"`. Keep the store shared across workers.
A retry can then distinguish a provider outage on one call from an unrelated
failure later in the turn. The [routing guide](reference.md#model-routing)
covers backups and how to inspect the result.

## Choose what a retry repeats

| Integration | Recorded work | Recovery cost |
| --- | --- | --- |
| Existing function | One Activity for the entire call, plus separate inbox read and result save Activities | A failure inside the call can repeat the full loop. A lost save acknowledgement repeats only the save. |
| Expensive helper | A child Workflow records evidence, synthesis, verification, archive and return separately | A snapshot retry reuses both model results. This adds a Workflow, Activity dispatches, history, the workspace lifecycle and a return turn. |
| Tool-by-tool loop | [WorkflowAgentLoop](../src/always_on_agents/workflows/agent_loop.py) records each model and tool call in the Session lab | More recorded steps and payloads. Recovery repeats only unfinished calls. Irreversible tools still need their own receipt. |

For example, if the last write fails after four model calls, a whole-turn retry can pay for all four again. With a recorded result for each call, only the write retries. Compare the two runs with the same injected fault.

```bash
uv run --locked pytest -q tests/test_scheduling_and_turns.py -k 'coarse_turn or fine_grained_turn'
uv run --locked pytest -q tests/test_assistant_research.py
```

For a new expensive tool, follow [the helper Workflow](../src/always_on_agents/workflows/assistant_research.py). Capture bounded inputs, record the expensive result, then do fallible writes separately. Put provider I/O in [Activities](../src/always_on_agents/activities/assistant_research.py). Keep reusable IDs and branching in the Workflow. A model response lost before Temporal records it can still cost another call.

## Connect real tools

**Inbound events.** Verify the provider's signature or OAuth subscription at your boundary. Map the authenticated subscription to the owner on the server. Fetch the changed record with a read-only client. For a calendar, use an event ID plus revision so an edit is a new occurrence. For a mailbox, use a stable message ID. Hash opaque provider keys to fit the allowed ID alphabet.

```python
from hashlib import sha256

async def calendar_changed(client, owner, calendar_id, event_id, revision, summary):
    identity = repr((calendar_id, event_id, revision)).encode()
    return await submit_event(
        client, settings, owner,
        event_id="cal:" + sha256(identity).hexdigest(),
        source="calendar", sender="Calendar", text=summary,
    )
```

Keep text within 4,000 characters. Never let webhook content select `user`, an owner, or an internal source. Reserve `user` for an authenticated owner request. Retry with the same payload and key if acceptance is uncertain. The event write and wake span SQLite and Temporal. A duplicate wake repairs an interrupted submission. A real connector should retain pending work until both succeed, as the [Slack bridge](../src/always_on_agents/slack_bot.py) does. Reconcile provider history separately after missed notifications.

**Reads.** Leave the connected samples off for real input. Retrieve the current document or calendar state in the agent Activity under the owner's credentials. The sample uses up to 14 earlier exchanges. Store durable facts or source references separately when they must outlive that window. The UI shows the last 100 events plus older pending decisions.

**Writes.** The local outbox is the destination here. For a remote provider, commit an outbox intent with approval in one transaction. Dispatch from a separate Activity, pass the stable message ID as the provider's idempotency key and record the provider receipt. Recheck revocation before dispatch. If the destination cannot deduplicate an uncertain request, reconcile before resending. Never give the model a direct approval tool.

**Hosting.** Replace the local user selector with authentication and server-side authorization. Use shared durable storage across hosts, scoped credentials, retention and payload protection. The local filesystem represents workspaces. No code here provisions a remote VM. [Slack setup](slack.md) describes the optional real bridge and its delivery limits.
