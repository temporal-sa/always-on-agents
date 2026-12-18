"""Two ways to connect a read-only agent. Copy the function that fits your application."""

from collections.abc import Awaitable, Callable

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from always_on_agents.agent.personal import RunTurn


def wrap_agent(ask: Callable[[str], Awaitable[str]]) -> RunTurn:
    """The existing agent accepts a question and returns a string."""

    async def run_turn(context: dict) -> dict:
        event = context["event"]
        if event["source"] != "user":
            # Start with owner requests. Add event handling only after restricting tools.
            return {"reply": "Recorded for review.", "attention": "quiet"}
        return {"reply": await ask(event["text"])}

    return run_turn


def wrap_workflow(client: Client, run, task_queue: str) -> RunTurn:
    """An existing Temporal Workflow already runs the agent's model and tools."""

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
