# Give your existing agent a durable inbox

Start with one question your agent already answers. Give each owner a Temporal Workflow and wrap the existing call in one Activity. Stop the worker, send the question, then restart the worker and send it again with the same ID. You should see one answer.

The [Workflow](../src/always_on_agents/workflows/assistant.py) keeps the queue, deadlines and pending decisions. The [agent Activity](../src/always_on_agents/activities/assistant.py) calls your code. A separate Activity publishes the answer to the [transcript](../src/always_on_agents/transcript.py). If publication fails, Temporal can retry it without calling the agent again.

The [two adapters](../examples/connect_agent.py) accept an async function or an existing Temporal Workflow. Both start with owner questions only. The examples assume read-only tools and a text answer. If your agent performs writes, move those behind an authorization check and make retries safe before connecting real sources.

| Your starting point | What to copy | What a retry repeats |
| --- | --- | --- |
| An async function that returns text | [Wrap the function](#1-keep-your-existing-loop) | The call can run again if its Activity fails. |
| An agent already running as a Temporal Workflow | [Rejoin its execution](#2-connect-an-agent-that-already-runs-on-temporal) | The adapter looks up the same execution by ID. |
| A costly investigation or tool loop | [Record expensive steps](#choose-what-a-retry-repeats) | Temporal can reuse results it has recorded. |

## Set up the integration

Run the adapter checks from this checkout. They start their own Temporal server and require no provider keys.

```bash
uv run --locked pytest -q tests/test_personal_assistant.py -k 'external_agent_adapter or read_only_example'
```

For the rest of this guide, keep a Temporal server running. For a local exercise, run `temporal server start-dev` in a separate terminal. From your own Python 3.12+ project, replace the path in the first line and run these commands beside your worker entry point.

```bash
sample=/absolute/path/to/always-on-agents
uv add "$sample"
cp -n "$sample/examples/connect_agent.py" .
export AGENT_DATA_DIR="$PWD/.assistant-data"
export AGENT_INTERACTIVE_QUEUE=my-assistant
```

Use the same Temporal namespace and queue for the client and worker. In both shells, set `AGENT_DATA_DIR` to the same absolute path before starting Python. The sample keeps completed turns and local delivery receipts there. Exclude it from version control. Use a fresh owner ID when switching queues because the Workflow ID, `assistant-{owner_id}`, stays the same.

## 1. Keep your existing loop

Your `async def ask(prompt: str) -> str` keeps its model, tools and SDK. Pass it to this entry point. The compact worker registers only the personal assistant Workflow and its turn Activities.

```python
from always_on_agents.assistant import assistant_worker
from always_on_agents.config import Settings
from always_on_agents.worker import connect
from connect_agent import wrap_agent

async def serve(ask):
    client = await connect()
    await assistant_worker(client, Settings.from_env(), wrap_agent(ask)).run()
```

Call `await serve(ask)` in the worker process. Use the [same request handler](#submit-an-owner-message) for either adapter.

## 2. Connect an agent that already runs on Temporal

Keep your agent’s existing Worker and data converter. Here `agent_client` is its configured Temporal client, `run` is the typed Workflow entry point such as `AgentWorkflow.run`, and `task_queue` is that agent’s queue. The assistant listens on the dedicated queue from setup.

```python
from always_on_agents.assistant import assistant_worker
from always_on_agents.config import Settings
from always_on_agents.worker import connect
from connect_agent import wrap_workflow

async def serve_existing(agent_client, run, task_queue):
    client = await connect()
    turn = wrap_workflow(agent_client, run, task_queue)
    await assistant_worker(client, Settings.from_env(), turn).run()
```

The adapter derives the agent’s Workflow ID from the owner and event ID. An Activity retry can rejoin the same execution while Temporal retains its history. Each new request needs its own ID. The assistant waits for the answer. For work longer than the five-minute Activity attempt, or to keep chat available during research, use the [helper pattern](#choose-what-a-retry-repeats).

## Submit an owner message

In an authenticated request handler, look up the owner on the server. Give each message a stable ID and reuse it on retries. Call `client = await connect()` once at startup.

```python
from always_on_agents.assistant import assistant_view, submit_event
from always_on_agents.config import Settings
from always_on_agents.worker import connect

async def accept_question(client, owner_id, message_id, text):
    return await submit_event(
        client, Settings.from_env(), owner_id, event_id=f"app:{message_id}",
        source="user", sender=owner_id, text=text,
    )

async def timeline(client, owner_id):
    view = await assistant_view(client, Settings.from_env(), owner_id)
    return view["timeline"]
```

`submit_event` uses a Temporal Update with Start. The worker can acknowledge intake before the model answers.

| Result | What happened |
| --- | --- |
| `True` | The Workflow queued a new message. |
| `False` | The Workflow recognized the same message. |
| `None` | The Update timed out. Temporal accepted a fallback Signal with the same ID. You can check the outcome after the worker catches up. |
| `ValueError` | The request failed validation or the worker found different content under that ID. |

Try `await accept_question(client, "alex", "q-42", "What overlaps my flight?")` with the worker stopped and Temporal running. Expect `None`. Start the worker, wait for the answer and repeat the call. Expect `False`. The Update and Signal can both arrive. The Workflow uses the message ID to recognize them as one request.

`await timeline(client, "alex")` should show one completed answer for `app:q-42`. The client queries the Workflow for current goals, queued messages and open review IDs, then joins those to the completed transcript. A Query needs a worker. If it times out, refresh after the worker returns. To inspect the same history in the sample UI, run `uv run agent-web` with the same environment and select `alex`.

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

**Follow-ups.** The [Workflow](../src/always_on_agents/workflows/assistant.py) waits for new work or the earliest deadline. For the flight example, Temporal keeps a 30-minute timer even if you stop the worker. The follow-up turn receives `source="follow_up"` when a worker is available. If the owner pauses the goal during that turn, the Workflow discards the stale answer. Continue-As-New carries the remaining queue, goals, permissions and open reviews into the next run.

**Interruptions.** When the view has an `interruptible_id`, the owner can call `await interrupt(client, settings, owner_id, interruptible_id)` from `always_on_agents.assistant`. A successful Stop discards that turn's proposal. It cannot undo writes or charges already made by your adapter. Send the correction with a new ID.

**Approvals.** The [owner's state](../src/always_on_agents/agent/assistant_state.py) checks the source, current permissions and exact proposal. Show the owner the saved draft or rule, then send their decision through `await review(client, settings, owner_id, event["id"], event["card"]["digest"], approve)` from `always_on_agents.assistant`. This Update requires a worker. If confirmation times out, refresh the conversation before retrying. Reviews expire after 24 hours.

An allow rule only skips the click for a direct command such as “Send the draft to jo@example.com” with exactly one pending owner-requested draft for that address. The application uses its saved text. Ambiguous requests require review. Blocking an address invalidates pending drafts to that address.

For delegated research, call `await verify_model_access(settings)` at startup and use [build_workers](../src/always_on_agents/worker.py) with `run_turn=your_callback`, a configured model, an executor and `settings.all_queues`. The callback must also render events with `source="research"`. Start the helper only from an owner request. Its result comes back as a separate event. The compact worker alone has no research or workspace worker.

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
call would use `f"{turn_id}/verify"`. If the provider is unavailable, the router
records the failed call and attempt in an Activity heartbeat. A retry uses the
backup only for that call when it sees the previous attempt's failure. A later
tool failure leaves the primary route in place. The [routing guide](reference.md#model-routing)
covers backups and how to inspect the result.

## Choose what a retry repeats

| Integration | Recorded work | Recovery cost |
| --- | --- | --- |
| Existing function | One Activity reads the context and runs the entire call. Another publishes the result. | A failure inside the call can repeat the full loop. A lost save acknowledgement repeats only the save. |
| Expensive helper | A child Workflow records evidence, synthesis, verification, archive and return separately | A snapshot retry reuses both model results. This adds a Workflow, Activity dispatches, history, the workspace lifecycle and a return turn. |
| Tool-by-tool loop | [WorkflowAgentLoop](../src/always_on_agents/workflows/agent_loop.py) records each model and tool call in the Session lab | More recorded steps and payloads. Recovery repeats only unfinished calls. Irreversible tools still need their own receipt. |

For example, if the last write fails after four model calls, a whole-turn retry can pay for all four again. With a recorded result for each call, only the write retries. Compare the two runs with the same injected fault.

```bash
uv run --locked pytest -q tests/test_scheduling_and_turns.py -k 'coarse_turn or fine_grained_turn'
uv run --locked pytest -q tests/test_assistant_research.py
```

For a new expensive tool, follow [the helper Workflow](../src/always_on_agents/workflows/assistant_research.py). Capture bounded inputs, record the expensive result, then do fallible writes separately. Put provider I/O in [Activities](../src/always_on_agents/activities/assistant_research.py). Keep reusable IDs and branching in the Workflow. A model response lost before Temporal records it can still cost another call.

## Connect real tools

The working [Google connector](google.md) is one pattern for a read-only tool. Follow a moved meeting from [sync_once](../src/always_on_agents/google_sync.py) to [context_for](../src/always_on_agents/transcript.py) and the [owner's agenda](../src/always_on_agents/agent/agenda.py). The connector saves the latest snapshot and a pending notification together. It retries a missed acknowledgement with the same event ID. A Signal carries opaque references and a summary. The agent Activity reads the current records when the worker is ready. No OAuth token enters the Workflow.

To adapt this for another calendar, map timed events to UTC start and end instants and give each occurrence a stable ID. Keep transparent events visible and mark them free. If the source returns an incomplete calendar, suppress free-time suggestions. Supply the owner's time zone for working hours. This example uses weekdays from 9 a.m. to 5 p.m. and displays the results in browser time.

An explicit meeting or email selection reaches your turn as `source="prep"`. Read `context["organizer"]["selected"]`. Return a brief or propose a draft to that sender. Owner edits and hand-typed drafts skip inference. The [organizer tests](../tests/test_organizer.py) change a task during inference, restart the worker and try to approve an outdated draft.

**Inbound events.** Verify the provider's signature or OAuth subscription at your boundary. Map the authenticated subscription to the owner on the server. Fetch the changed record with a read-only client. For a calendar, use an event ID plus revision so an edit is a new occurrence. For a mailbox, use a stable message ID. Hash opaque provider keys to fit the allowed ID alphabet.

```python
from hashlib import sha256

from always_on_agents.assistant import signal_event
from always_on_agents.config import Settings

async def calendar_changed(client, owner, calendar_id, event_id, revision, summary):
    identity = repr((calendar_id, event_id, revision)).encode()
    await signal_event(
        client, Settings.from_env(), owner,
        event_id="cal:" + sha256(identity).hexdigest(),
        source="calendar", sender="Calendar", text=summary,
    )
```

`signal_event` uses Signal with Start. A successful return means Temporal has recorded the event, even with the worker stopped. It gives no duplicate or conflict decision. Acknowledge the webhook after this call succeeds. If you lose the response, retry with the same payload and key. The [Slack bridge](../src/always_on_agents/slack_bot.py) uses the same intake path, as does the [research helper](../src/always_on_agents/activities/assistant_research.py) when it returns a result.

Keep text within 4,000 characters. Reserve `source="user"` for an authenticated owner request. Never let webhook content select the owner or an internal source. Reconcile missed notifications against provider history separately.

**Reads.** Leave the connected samples off for real input. Retrieve the current document or calendar state in the agent Activity under the owner's credentials. The sample uses up to 14 earlier exchanges. Store durable facts or source references separately when they must outlive that window. The UI shows the last 100 events plus older pending decisions.

**Writes.** The local outbox is the destination here. For a remote provider, commit an outbox intent with approval in one transaction. Dispatch from a separate Activity, pass the stable message ID as the provider's idempotency key and record the provider receipt. Recheck revocation before dispatch. If the destination cannot deduplicate an uncertain request, reconcile before resending. Never give the model a direct approval tool.

**Hosting.** Replace the local user selector with authentication and server-side authorization. Use shared durable storage across hosts, scoped credentials, retention and payload protection. The local filesystem represents workspaces. No code here provisions a remote VM. [Slack setup](slack.md) describes the optional real bridge and its delivery limits.
