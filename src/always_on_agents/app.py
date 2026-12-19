"""Start work and handle retries for the Session lab and CLI examples.

The application owns its database rows. Temporal owns execution. Choose
the duplicate handling that matches the request.

* A turn, check or summary has one result. Recover it only for the same input.
* The pool is shared. USE_EXISTING keeps the current pool running.
* An explicit memory flush returns False when consolidation is already running.
* A feedback Activity saves the interaction and signals consolidation.
"""

from __future__ import annotations

import uuid
from datetime import timedelta

from temporalio.client import ActivityHandle, Client, WorkflowExecutionStatus, WorkflowHandle
from temporalio.common import ActivityIDReusePolicy, RetryPolicy, WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ActivityAlreadyStartedError, WorkflowAlreadyStartedError

from .activities.agent import AgentActivities
from .config import Settings
from .domain import (
    ApprovalDecision,
    BriefingTurnInput,
    ConsolidationInput,
    InteractionRecord,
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
from .workflows.briefing import BriefingTurnWorkflow
from .workflows.memory import MemoryConsolidationWorkflow, consolidation_workflow_id
from .workflows.portfolio import PortfolioCheckWorkflow, PortfolioSummaryWorkflow
from .workflows.session import SessionWorkflow
from .workflows.workspace import WorkspaceLeaseWorkflow, WorkspacePoolWorkflow, lease_workflow_id


async def _recover_submission(
    client: Client, workflow_type: type, conflict: WorkflowAlreadyStartedError, request: object
) -> WorkflowHandle:
    """A repeated ID may belong to another owner or even a different kind of work."""
    # The start event is available even after completion or with no Worker online.
    existing = client.get_workflow_handle_for(workflow_type.run, conflict.workflow_id, run_id=conflict.run_id)
    first = await anext(existing.fetch_history_events(page_size=1))
    start = first.workflow_execution_started_event_attributes
    if start.workflow_type.name == workflow_type.__name__:
        (original,) = await client.data_converter.decode(start.input.payloads, [type(request)])
        if original == request:
            return existing
    raise ValueError("This Workflow ID already names a different request.") from None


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
        return await _recover_submission(client, BriefingTurnWorkflow, err, request)


# -- portfolio submissions -----------------------------------------------------


async def start_portfolio_check(
    client: Client, settings: Settings, user_id: str, check_id: str, *, delay: timedelta = timedelta(0)
) -> WorkflowHandle[PortfolioCheckWorkflow, PortfolioCheckOutcome]:
    await ensure_pool(client, settings)
    request = PortfolioCheckInput(user_id, settings.pool_workflow_id)
    try:
        return await client.start_workflow(
            PortfolioCheckWorkflow.run,
            request,
            id=check_id,
            task_queue=settings.scheduled_queue,
            memo={"user_id": user_id},
            start_delay=delay,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError as err:
        return await _recover_submission(client, PortfolioCheckWorkflow, err, request)


async def start_portfolio_summary(client: Client, settings: Settings, user_id: str, summary_id: str) -> WorkflowHandle:
    request = PortfolioSummaryInput(user_id)
    try:
        return await client.start_workflow(
            PortfolioSummaryWorkflow.run,
            request,
            id=summary_id,
            task_queue=settings.scheduled_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError as err:
        return await _recover_submission(client, PortfolioSummaryWorkflow, err, request)


# -- memory --------------------------------------------------------------------


async def record_interaction(
    client: Client,
    settings: Settings,
    user_id: str,
    text: str,
    *,
    interaction_id: str | None = None,
    batch_size: int = 5,
    max_wait: timedelta = timedelta(hours=1),
) -> ActivityHandle[None]:
    """Submit feedback even while workers are offline. Reuse the ID on a client retry.

    The returned handle confirms acceptance. Its result confirms that the
    worker saved this source and notified the user's consolidation Workflow.
    """
    if interaction_id is not None and (not interaction_id.strip() or "/" in interaction_id):
        raise ValueError("Use a nonempty feedback ID without a slash.")
    key = f"feedback-{user_id}/{interaction_id or uuid.uuid4().hex}"
    record = InteractionRecord(
        user_id, key, text, batch_size=batch_size, max_wait_seconds=int(max_wait.total_seconds())
    )
    try:
        return await client.start_activity(
            AgentActivities.record_interaction,
            record,
            id=key,
            task_queue=settings.background_queue,
            start_to_close_timeout=timedelta(minutes=1),
            id_reuse_policy=ActivityIDReusePolicy.REJECT_DUPLICATE,
            retry_policy=RetryPolicy(maximum_interval=timedelta(minutes=1)),
        )
    except ActivityAlreadyStartedError as err:
        existing = client.get_activity_handle(key, run_id=err.run_id)
        prior = await existing.describe(include_input=True)
        if prior.activity_type == "record_interaction" and await prior.input([InteractionRecord]) == [record]:
            return existing
        raise ValueError("This feedback ID already names a different request.") from None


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


async def write_workspace_file(client: Client, workspace_id: str, name: str, text: str) -> str:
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
