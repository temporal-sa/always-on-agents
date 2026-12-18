# Use a pattern in your project

Start with a whole-turn Activity if you already have a function that runs an
agent turn. Temporal can schedule that function now or later, dispatch it to
your Worker, and retry it after failure. Your application keeps the agent
runtime, model client, and data.

## Schedule an existing agent turn

Copy this into your project and replace the `my_agent` import with your async
agent entry point. Give each logical job a stable `request_id` unique in your
Temporal namespace. Pass that ID through to any delivery or other external
write the turn performs so the destination can recognize a retry.

```python
from datetime import timedelta

from temporalio import activity
from temporalio.client import Client
from temporalio.common import ActivityIDReusePolicy, RetryPolicy
from temporalio.exceptions import ActivityAlreadyStartedError
from temporalio.worker import Worker

from my_agent import run_turn

TASK_QUEUE = "agent-turns"


@activity.defn
async def run_agent_turn(user_id: str, request_id: str) -> str:
    return await run_turn(user_id, request_id=request_id)


async def run_worker(client: Client) -> None:
    await Worker(client, task_queue=TASK_QUEUE, activities=[run_agent_turn]).run()


async def submit_turn(
    client: Client, user_id: str, request_id: str, delay: timedelta = timedelta(0)
) -> bool:
    try:
        await client.start_activity(
            run_agent_turn,
            args=[user_id, request_id],
            id=request_id,
            task_queue=TASK_QUEUE,
            start_to_close_timeout=timedelta(minutes=10),
            start_delay=delay,
            id_reuse_policy=ActivityIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
            retry_policy=RetryPolicy(maximum_attempts=5),
        )
    except ActivityAlreadyStartedError:
        return False
    return True
```

Call `run_worker(client)` from your Worker process. From your request handler,
call `submit_turn(client, user_id, request_id)` to start now or pass a delay
such as `timedelta(minutes=5)`. A duplicate submission returns `False` if the
job is pending, running, or already succeeded. To read the result, use
`await client.get_activity_handle(request_id, result_type=str).result()`.

A retry can repeat the entire turn. Use this boundary when the agent runtime
already owns the loop and its side effects can safely retry. The sample's
[scheduling helper](../src/always_on_agents/scheduling.py) and
[briefing Activity](../src/always_on_agents/activities/agent.py) also show
periodic heartbeats for a long-running call.

## Choose a different boundary when needed

| What you need | Where to start | What your application supplies |
|---|---|---|
| Resume after a recorded model call when a later tool fails | [Workflow agent loop](../src/always_on_agents/workflows/agent_loop.py) and [model and tool Activities](../src/always_on_agents/activities/agent.py) | Model and tool implementations. Each external effect needs a stable operation ID. |
| Keep chat available while a helper works | [Research Workflow](../src/always_on_agents/workflows/briefing.py) and [session callbacks](../src/always_on_agents/workflows/session.py) | Reserve a turn before dispatch. Signal the job ID to the originating session, check ownership at lookup, and collect the result once. [Try it with separate workers](../README.md#what-wakes-a-conversation). |
| Cancel a pending reminder | [Session timer tools](../src/always_on_agents/workflows/session.py) and [wake-up Activities](../src/always_on_agents/activities/agent.py) | Give the delayed job a stable ID. Confirm cancellation with the scheduler before clearing it from the session. |
| Save findings now and deliver them on a separate schedule | [Portfolio Workflows](../src/always_on_agents/workflows/portfolio.py) and [portfolio Activities](../src/always_on_agents/activities/portfolio.py) | A findings store and a delivery adapter that deduplicates by message ID. |

The [article-to-code map](../README.md#article-to-code) also points to memory
publication, workspace save-and-release, and session approvals.
