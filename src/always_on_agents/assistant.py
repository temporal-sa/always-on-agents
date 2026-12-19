"""Personal assistant entry points. Temporal accepts the work, even between workers."""

from __future__ import annotations

import asyncio
import re
from contextlib import suppress
from datetime import timedelta
from typing import TYPE_CHECKING

from temporalio.client import (
    Client,
    WithStartWorkflowOperation,
    WorkflowUpdateFailedError,
    WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from . import transcript
from .agent.assistant_state import AssistantState, validate_schedule
from .config import Settings
from .store import AppStore
from .workflows.assistant import AssistantWorkflow, Conversation

if TYPE_CHECKING:
    from temporalio.worker import Worker

    from .agent.personal import RunTurn

RESPONSE_TIMEOUT = timedelta(seconds=4)
CLOSED = "This conversation has closed. Restore its history or use a new owner ID."


def _start(settings: Settings, user: str) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", user):
        raise ValueError("Invalid user ID")
    return {
        "id": f"assistant-{user}",
        # An empty chain must never reuse an old owner's sequence numbers or permissions.
        "id_reuse_policy": WorkflowIDReusePolicy.REJECT_DUPLICATE,
        "task_queue": settings.interactive_queue,
        "args": [user, settings.background_queue, settings.pool_workflow_id, Conversation(AssistantState(user))],
    }


def _event(event_id: str, source: str, sender: str, text: str) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", event_id):
        raise ValueError("Invalid event ID")
    if event_id.startswith(("start:", "morning:", "follow:")) or (
        event_id.startswith("research:") and source != "research"
    ):
        raise ValueError("Use a distinct source prefix for incoming events")
    if source not in {"mail", "calendar", "chat", "user", "research", "slack"}:
        raise ValueError("Unknown source")
    if not text.strip() or len(text) > 4000 or not 1 <= len(sender) <= 120:
        raise ValueError("Expected a sender and a message of 1–4000 characters")
    return {"id": event_id, "source": source, "sender": sender, "text": text.strip()}


async def signal_event(
    client: Client, settings: Settings, user_id: str, *, event_id: str, source: str, sender: str, text: str
) -> None:
    """Acknowledge durable intake without waiting for a worker or a model."""
    try:
        await client.start_workflow(
            AssistantWorkflow.run,
            **_start(settings, user_id),
            start_signal="enqueue",
            start_signal_args=[_event(event_id, source, sender, text)],
        )
    except WorkflowAlreadyStartedError as err:
        raise ValueError(CLOSED) from err


async def _update(client: Client, settings: Settings, user: str, method, *args):
    start = WithStartWorkflowOperation(
        AssistantWorkflow.run, **_start(settings, user), id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING
    )
    # An accepted Update can keep running after the first RPC returns.
    deadline = asyncio.timeout(RESPONSE_TIMEOUT.total_seconds())
    try:
        async with deadline:
            return await client.execute_update_with_start_workflow(
                method, args=args, start_workflow_operation=start, rpc_timeout=RESPONSE_TIMEOUT
            )
    except WorkflowUpdateFailedError as err:
        raise ValueError(err.cause.message) from err
    except WorkflowAlreadyStartedError as err:
        with suppress(WorkflowAlreadyStartedError):
            await start.workflow_handle()
        raise ValueError(CLOSED) from err
    except (WorkflowUpdateRPCTimeoutOrCancelledError, TimeoutError) as err:
        # Update-With-Start reports a failed RPC to both the Update and its start handle.
        with suppress(RPCError, asyncio.CancelledError):
            await start.workflow_handle()
        if isinstance(err.__cause__, asyncio.CancelledError) and not deadline.expired():
            raise err.__cause__ from None
        raise TimeoutError("Could not confirm the decision. Refresh the conversation before retrying.") from err


async def submit_event(
    client: Client, settings: Settings, user_id: str, *, event_id: str, source: str, sender: str, text: str
) -> bool | None:
    """Return True for new work, False for a duplicate or None for an offline receipt.

    On a lost acknowledgement the same ID can arrive as both an Update and
    a Signal. The Workflow admits it once. Use signal_event for webhooks.
    """
    event = _event(event_id, source, sender, text)
    try:
        return await _update(client, settings, user_id, AssistantWorkflow.submit, event)
    except TimeoutError:
        await signal_event(client, settings, user_id, event_id=event_id, source=source, sender=sender, text=text)
        return None


async def configure(
    client: Client, settings: Settings, user: str, enabled: bool, timezone: str, morning_at: str
) -> None:
    validate_schedule(timezone, morning_at)
    await _update(client, settings, user, AssistantWorkflow.configure, enabled, timezone, morning_at)


async def pause_goal(client: Client, settings: Settings, user: str, goal_id: str) -> None:
    await _update(client, settings, user, AssistantWorkflow.pause_goal, goal_id)


async def interrupt(client: Client, settings: Settings, user: str, event_id: str) -> bool:
    return await _update(client, settings, user, AssistantWorkflow.interrupt, event_id)


async def review(client: Client, settings: Settings, user: str, event_id: str, digest: str, approve: bool) -> str:
    return await _update(client, settings, user, AssistantWorkflow.review, event_id, digest, approve)


async def assistant_view(client: Client, settings: Settings, user_id: str, *, store: AppStore | None = None) -> dict:
    """Join the current agenda and pending inputs to the completed transcript."""
    handle = client.get_workflow_handle(f"assistant-{user_id}")
    try:
        snapshot = await handle.query(AssistantWorkflow.current, rpc_timeout=RESPONSE_TIMEOUT)
        if snapshot is None:
            await handle.signal(AssistantWorkflow.wake)
            raise TimeoutError("Upgrading this conversation. Refresh in a moment.")
    except RPCError as err:
        if err.status == RPCStatusCode.DEADLINE_EXCEEDED:
            raise TimeoutError("Waiting for the assistant worker.") from err
        if err.status != RPCStatusCode.NOT_FOUND:
            raise
        snapshot = {"profile": AssistantState(user_id).profile, "queued": [], "pending_ids": []}
    if store is None:
        store = await asyncio.to_thread(AppStore, settings.data_dir)
    return await asyncio.to_thread(transcript.view, store, user_id, **snapshot)


def assistant_worker(client: Client, settings: Settings, run_turn: RunTurn) -> Worker:
    """Wrap an existing async turn without starting the demo's other workers.

    Use a dedicated interactive queue. The optional research helper requires
    a background worker from worker.build_workers on the background queue.
    """
    from temporalio.worker import Worker

    from .activities.assistant import AssistantActivities

    steps = AssistantActivities(AppStore(settings.data_dir), run_turn)
    return Worker(
        client,
        task_queue=settings.interactive_queue,
        workflows=[AssistantWorkflow],
        activities=steps.registered(),
    )
