"""Application-side entry points: what an API server or chat backend would call.

These are thin. They record what the application owns (its database rows) and
hand the rest to Temporal: start or signal a Workflow, send an Update, read a
Query. None of them waits for the work itself to finish.

Most of what makes them safe is in the Workflow ID and the conflict policy:

* ``USE_EXISTING``: "make sure it is running". Starting twice is harmless
  (``ensure_pool``, portfolio submissions).
* ``FAIL``: "start one, and tell me if one is already running"
  (``consolidate_now``).
* Signal-with-start: "deliver this, starting the Workflow if needed"
  (``notify_consolidation``).
"""

from __future__ import annotations

from datetime import timedelta

from temporalio.client import Client, WorkflowExecutionStatus, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from .config import Settings
from .domain import (
    ApprovalDecision,
    BriefingTurnInput,
    ConsolidationInput,
    LeaseInput,
    MessageAccepted,
    PoolConfig,
    PoolInput,
    PortfolioCheckInput,
    PortfolioCheckOutcome,
    PortfolioSummaryInput,
    SendMessageInput,
    SessionEvent,
    SessionInput,
    SessionStatus,
    TurnOutcome,
)
from .store import AppStore
from .workflows.briefing import BriefingTurnWorkflow
from .workflows.memory import MemoryConsolidationWorkflow, consolidation_workflow_id
from .workflows.portfolio import PortfolioCheckWorkflow, PortfolioSummaryWorkflow
from .workflows.session import SessionWorkflow
from .workflows.workspace import WorkspaceLeaseWorkflow, WorkspacePoolWorkflow, lease_workflow_id

# -- interactive turns --------------------------------------------------------


async def start_turn(
    client: Client, settings: Settings, user_id: str, turn_id: str, *, deliver: bool = True
) -> WorkflowHandle[BriefingTurnWorkflow, TurnOutcome]:
    """A repeated request can recover its result, including after the turn closes."""
    request = BriefingTurnInput(user_id=user_id, deliver=deliver)
    try:
        return await client.start_workflow(
            BriefingTurnWorkflow.run,
            request,
            id=turn_id,
            task_queue=settings.interactive_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError as err:
        # Check the original request before returning another run's result.
        existing = client.get_workflow_handle_for(BriefingTurnWorkflow.run, turn_id, run_id=err.run_id)
        first = await anext(existing.fetch_history_events(page_size=1))
        start = first.workflow_execution_started_event_attributes
        if start.workflow_type.name == "BriefingTurnWorkflow":
            (original,) = await client.data_converter.decode(start.input.payloads, [BriefingTurnInput])
            if original == request:
                return existing
        raise ValueError("This turn ID already names a different request.") from None


# -- portfolio submissions -----------------------------------------------------


async def start_portfolio_check(
    client: Client, settings: Settings, user_id: str, check_id: str, *, delay: timedelta = timedelta(0)
) -> WorkflowHandle[PortfolioCheckWorkflow, PortfolioCheckOutcome]:
    await ensure_pool(client, settings)
    try:
        return await client.start_workflow(
            PortfolioCheckWorkflow.run,
            PortfolioCheckInput(user_id, settings.pool_workflow_id),
            id=check_id,
            task_queue=settings.scheduled_queue,
            memo={"user_id": user_id},
            start_delay=delay,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        return client.get_workflow_handle(check_id, result_type=PortfolioCheckOutcome)


async def start_portfolio_summary(client: Client, settings: Settings, user_id: str, summary_id: str) -> WorkflowHandle:
    try:
        return await client.start_workflow(
            PortfolioSummaryWorkflow.run,
            PortfolioSummaryInput(user_id),
            id=summary_id,
            task_queue=settings.scheduled_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        return client.get_workflow_handle(summary_id, result_type=str)


# -- memory --------------------------------------------------------------------


async def record_interaction(
    client: Client,
    store: AppStore,
    settings: Settings,
    user_id: str,
    text: str,
    *,
    batch_size: int = 5,
    max_wait: timedelta = timedelta(hours=1),
) -> str:
    """Save the interaction (the application's source of truth), then notify
    the user's consolidation Workflow, starting it if it is not running.

    If the notification fails, the interaction is still unprocessed in the
    database, and the next batch picks it up.
    """
    interaction_id = store.record_interaction(user_id, text)
    await notify_consolidation(client, settings, user_id, interaction_id, batch_size=batch_size, max_wait=max_wait)
    return interaction_id


async def notify_consolidation(
    client: Client,
    settings: Settings,
    user_id: str,
    interaction_id: str,
    *,
    batch_size: int = 5,
    max_wait: timedelta = timedelta(hours=1),
) -> None:
    """Tell the user's consolidation Workflow about a saved interaction (signal-with-start)."""
    # agent(constraint): batch_size and max_wait apply only when this call starts the run.
    # A running Workflow keeps the values it started with.
    await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id=user_id, batch_size=batch_size, max_wait_seconds=int(max_wait.total_seconds())),
        id=consolidation_workflow_id(user_id),
        task_queue=settings.background_queue,
        start_signal="interaction_recorded",
        start_signal_args=[interaction_id],
    )


async def consolidate_now(client: Client, settings: Settings, user_id: str) -> bool:
    """Start a consolidation run for whatever is pending.

    Uses the fixed per-user Workflow ID with the Fail conflict policy, so a
    second start is rejected while one is running. Returns False in that case
    (the running Workflow will reach the pending interactions itself).
    """
    try:
        await client.start_workflow(
            MemoryConsolidationWorkflow.run,
            ConsolidationInput(user_id=user_id, flush_now=True),
            id=consolidation_workflow_id(user_id),
            task_queue=settings.background_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
        )
    except WorkflowAlreadyStartedError:
        return False
    return True


async def retry_memory_publication(client: Client, user_id: str) -> None:
    await client.get_workflow_handle(consolidation_workflow_id(user_id)).signal(
        MemoryConsolidationWorkflow.retry_publication
    )


# -- workspaces ------------------------------------------------------------------


async def ensure_pool(client: Client, settings: Settings, config: PoolConfig | None = None) -> None:
    await client.start_workflow(
        WorkspacePoolWorkflow.run,
        PoolInput(config=config or PoolConfig()),
        id=settings.pool_workflow_id,
        task_queue=settings.background_queue,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
    )


async def open_workspace(
    client: Client, settings: Settings, workspace_id: str, *, idle_timeout: timedelta = timedelta(minutes=5)
) -> bool:
    """Open a lease. Return False when the existing lease kept its settings."""
    try:
        await client.start_workflow(
            WorkspaceLeaseWorkflow.run,
            LeaseInput(
                workspace_id=workspace_id,
                idle_timeout_seconds=int(idle_timeout.total_seconds()),
                pool_workflow_id=settings.pool_workflow_id,
            ),
            id=lease_workflow_id(workspace_id),
            task_queue=settings.background_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
        )
    except WorkflowAlreadyStartedError:
        return False
    return True


async def write_workspace_file(client: Client, store: AppStore, workspace_id: str, name: str, text: str) -> str:
    """Simulate the agent editing a scratch file in its workspace."""
    handle = client.get_workflow_handle(lease_workflow_id(workspace_id))
    return await handle.execute_update(WorkspaceLeaseWorkflow.write_file, args=[name, text])


# -- sessions ----------------------------------------------------------------------


def session_handle(client: Client, session_id: str) -> WorkflowHandle[SessionWorkflow, str]:
    return client.get_workflow_handle_for(SessionWorkflow.run, f"session-{session_id}")


class SessionConflictError(ValueError):
    """A requested session ID is already in use and cannot be attached."""


async def start_session(
    client: Client,
    settings: Settings,
    session_id: str,
    user_id: str,
    *,
    approval_timeout: timedelta = timedelta(minutes=15),
    idle_timeout: timedelta = timedelta(hours=1),
) -> None:
    try:
        await client.start_workflow(
            SessionWorkflow.run,
            SessionInput(
                session_id=session_id,
                user_id=user_id,
                idle_timeout_seconds=int(idle_timeout.total_seconds()),
                approval_timeout_seconds=int(approval_timeout.total_seconds()),
            ),
            id=f"session-{session_id}",
            task_queue=settings.interactive_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        existing = session_handle(client, session_id)
        desc = await existing.describe()
        if desc.workflow_type != "SessionWorkflow":
            raise SessionConflictError("This session ID is already used for different work.") from None
        if desc.status != WorkflowExecutionStatus.RUNNING:
            raise
        # The start event identifies the owner even when no Worker can answer a Query.
        run = client.get_workflow_handle(existing.id, run_id=desc.run_id)
        first = await anext(run.fetch_history_events(page_size=1))
        (request,) = await client.data_converter.decode(
            first.workflow_execution_started_event_attributes.input.payloads, [SessionInput]
        )
        if request.user_id != user_id:
            raise SessionConflictError("This session ID belongs to a different demo user.") from None


async def send_session_message(
    client: Client, session_id: str, client_message_id: str, text: str, mode: str = "auto"
) -> MessageAccepted:
    # The Update returns once the message is accepted, not when the work is done.
    message = SendMessageInput(client_message_id, text, mode)
    return await session_handle(client, session_id).execute_update(
        SessionWorkflow.send_message, message, id=f"send-{message.fingerprint()}"
    )


async def session_events(client: Client, session_id: str, after_seq: int = 0) -> list[SessionEvent]:
    return await session_handle(client, session_id).query(SessionWorkflow.events_since, after_seq)


async def session_status(client: Client, session_id: str) -> SessionStatus:
    return await session_handle(client, session_id).query(SessionWorkflow.status)


async def decide_approval(client: Client, session_id: str, approval_id: str, digest: str, approve: bool) -> str:
    return await session_handle(client, session_id).execute_update(
        SessionWorkflow.decide_approval, ApprovalDecision(approval_id, approve, digest)
    )
