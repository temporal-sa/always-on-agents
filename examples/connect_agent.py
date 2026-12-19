"""Bridge an existing read-only agent to the personal assistant's turn Activity.

Copy this file beside your worker. Choose wrap_agent for an async function
or wrap_workflow for a Temporal Workflow. Both accept only owner questions
and expect a text answer. See docs/use-a-pattern.md for worker setup.
"""

from collections.abc import Awaitable, Callable

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from always_on_agents.agent.personal import RunTurn


def wrap_agent(ask: Callable[[str], Awaitable[str]]) -> RunTurn:
    """A failed Activity can repeat the call, so keep writes outside ask."""

    async def run_turn(context: dict) -> dict:
        event = context["event"]
        if event["source"] != "user":
            # Start with owner requests. Add event handling only after restricting tools.
            return {"reply": "Recorded for review.", "attention": "quiet"}
        return {"reply": await ask(event["text"])}

    return run_turn


def wrap_workflow(client: Client, run, task_queue: str) -> RunTurn:
    """The existing Workflow owns model and tool retries. Rejoin it by turn ID."""

    async def run_turn(context: dict) -> dict:
        event = context["event"]
        if event["source"] != "user":
            return {"reply": "Recorded for review.", "attention": "quiet"}

        workflow_id = "existing-" + context["turn_id"]
        try:
            handle = await client.start_workflow(
                run,
                event["text"],
                id=workflow_id,
                task_queue=task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            # An Activity retry can rejoin the same running or completed execution.
            handle = client.get_workflow_handle(workflow_id)
        return {"reply": await handle.result()}

    return run_turn
