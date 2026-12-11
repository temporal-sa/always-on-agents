"""The article's complete example: check hourly, report daily, alert independently.

Code owns the process around the model. A check leases compute, restores files,
records the model result, saves a finding, snapshots, and releases. Delivery is
an independent child Workflow that survives completion of the check. Routine
findings wait for the morning Schedule; provider failures repeat only delivery.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import replace
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from ..activities.portfolio import PortfolioActivities
    from ..activities.workspace import WorkspaceActivities
    from ..agent.portfolio import PORTFOLIO_OUTPUT_SCHEMA, PORTFOLIO_SYSTEM, alert_message_id
    from ..domain import (
        ClaimRequest,
        ModelRequest,
        PortfolioCheckInput,
        PortfolioCheckOutcome,
        PortfolioDeliveryInput,
        PortfolioFindingInput,
        PortfolioSummaryInput,
        PortfolioWork,
        ReleaseRequest,
        RestoreRequest,
        SnapshotRequest,
    )
    from .agent_loop import HEARTBEAT_TIMEOUT, MODEL_RETRY, TOOL_RETRY
    from .briefing import DELIVERY_RETRY
    from .workspace import PROVIDER_RETRY

WORKSPACE_TOOL_RETRY = replace(TOOL_RETRY, non_retryable_error_types=["StaleWorkspaceLeaseError"])


async def start_delivery(request: PortfolioDeliveryInput) -> str:
    job_id = f"delivery-{request.message_id}"
    # Await the start, not the result. ABANDON keeps delivery alive after this
    # parent completes; a worker outage between commands cannot lose the handoff.
    try:
        await workflow.start_child_workflow(
            PortfolioDeliveryWorkflow.run,
            request,
            id=job_id,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            parent_close_policy=ParentClosePolicy.ABANDON,
        )
    except WorkflowAlreadyStartedError:
        pass  # Another check of the same feed event already handed this alert off.
    return job_id


@workflow.defn
class PortfolioDeliveryWorkflow:
    @workflow.run
    async def run(self, request: PortfolioDeliveryInput) -> bool:
        return await workflow.execute_activity_method(
            PortfolioActivities.deliver_portfolio,
            request,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=DELIVERY_RETRY,
            summary=f"deliver portfolio {request.kind}",
        )


@workflow.defn
class PortfolioCheckWorkflow:
    def __init__(self) -> None:
        self._stage = "starting"
        self._vm_id: str | None = None

    @workflow.query
    def progress(self) -> dict[str, Any]:
        return {"stage": self._stage, "vm_id": self._vm_id}

    @workflow.run
    async def run(self, request: PortfolioCheckInput) -> PortfolioCheckOutcome:
        check_id = workflow.info().workflow_id
        fenced = workflow.patched("portfolio-fenced-workspace-cleanup")
        owner_run_id = workflow.info().run_id if fenced else ""
        cancel_activity = (
            workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED
            if fenced
            else workflow.ActivityCancellationType.TRY_CANCEL
        )
        workspace_id = "portfolio-" + hashlib.sha256(request.user_id.encode()).hexdigest()[:20]
        self._stage = "claiming workspace"
        self._vm_id = await workflow.execute_activity_method(
            WorkspaceActivities.claim_vm,
            ClaimRequest(workspace_id, check_id, request.pool_workflow_id, owner_run_id),
            start_to_close_timeout=timedelta(minutes=10),
            cancellation_type=cancel_activity,
            retry_policy=PROVIDER_RETRY,
        )
        work = PortfolioWork(check_id, request.user_id, self._vm_id, owner_run_id)
        delivery_id = ""
        cleanup_required = True
        try:
            if fenced and workflow.cancellation_reason() is not None:
                raise asyncio.CancelledError
            self._stage = "restoring files"
            await workflow.execute_activity_method(
                WorkspaceActivities.restore_workspace,
                RestoreRequest(workspace_id, self._vm_id, owner_run_id),
                start_to_close_timeout=timedelta(minutes=2),
                cancellation_type=cancel_activity,
                retry_policy=PROVIDER_RETRY,
            )
            if fenced and workflow.cancellation_reason() is not None:
                raise asyncio.CancelledError
            self._stage = "preparing inputs"
            context = await workflow.execute_activity_method(
                PortfolioActivities.prepare_portfolio_check,
                work,
                start_to_close_timeout=timedelta(minutes=1),
                cancellation_type=cancel_activity,
                retry_policy=WORKSPACE_TOOL_RETRY if fenced else TOOL_RETRY,
            )
            if fenced and workflow.cancellation_reason() is not None:
                raise asyncio.CancelledError
            self._stage = "analyzing portfolio"
            finding = await workflow.execute_activity_method(
                PortfolioActivities.assess_portfolio,
                ModelRequest(
                    purpose="portfolio",
                    system=PORTFOLIO_SYSTEM,
                    messages=[{"role": "user", "content": json.dumps(context)}],
                    output_schema=PORTFOLIO_OUTPUT_SCHEMA,
                    log_key=check_id,
                ),
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=HEARTBEAT_TIMEOUT,
                retry_policy=MODEL_RETRY,
            )
            if fenced and workflow.cancellation_reason() is not None:
                raise asyncio.CancelledError
            self._stage = "saving finding"
            check = await workflow.execute_activity_method(
                PortfolioActivities.save_portfolio_finding,
                PortfolioFindingInput(work, finding),
                start_to_close_timeout=timedelta(minutes=1),
                cancellation_type=cancel_activity,
                retry_policy=WORKSPACE_TOOL_RETRY if fenced else TOOL_RETRY,
            )
            if fenced and workflow.cancellation_reason() is not None:
                raise asyncio.CancelledError
            if check["finding"]["urgency"] == "urgent":
                self._stage = "handing off urgent alert"
                delivery_id = await start_delivery(
                    PortfolioDeliveryInput(
                        request.user_id,
                        "alert",
                        check_id,
                        alert_message_id(request.user_id, check["context"]["snapshot"]),
                    )
                )
        except asyncio.CancelledError:
            cleanup_required = workflow.cancellation_reason() is not None
            raise
        except GeneratorExit:
            cleanup_required = False
            raise
        finally:
            # Do not release compute while its only copy of the files is local.
            # This step also runs when analysis exhausts its retry policy.
            if fenced and cleanup_required:
                cleanup = asyncio.create_task(self._save_and_release(request, workspace_id, owner_run_id))
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    if workflow.cancellation_reason() is not None:
                        await asyncio.shield(cleanup)
                    raise
            elif not fenced:
                self._stage = "saving files"
                await workflow.execute_activity_method(
                    WorkspaceActivities.snapshot_workspace,
                    SnapshotRequest(workspace_id, self._vm_id, f"snapshot-{workflow.info().run_id}"),
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=PROVIDER_RETRY,
                )
                await workflow.get_external_workflow_handle(request.pool_workflow_id).signal(
                    "release",
                    ReleaseRequest(workspace_id, self._vm_id, check_id),
                )
        self._stage = "done"
        return PortfolioCheckOutcome(check_id, check["finding"]["urgency"], delivery_id)

    async def _save_and_release(self, request: PortfolioCheckInput, workspace_id: str, owner_run_id: str) -> None:
        self._stage = "saving files"
        await workflow.execute_activity_method(
            WorkspaceActivities.snapshot_workspace,
            SnapshotRequest(workspace_id, self._vm_id, f"snapshot-{owner_run_id}", owner_run_id),
            start_to_close_timeout=timedelta(minutes=2),
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            retry_policy=PROVIDER_RETRY,
        )
        await workflow.get_external_workflow_handle(request.pool_workflow_id).signal(
            "release", ReleaseRequest(workspace_id, self._vm_id, workflow.info().workflow_id, owner_run_id)
        )


@workflow.defn
class PortfolioSummaryWorkflow:
    @workflow.run
    async def run(self, request: PortfolioSummaryInput) -> str:
        summary_id = workflow.info().workflow_id
        ids = await workflow.execute_activity_method(
            PortfolioActivities.prepare_portfolio_summary,
            args=[request.user_id, summary_id],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=TOOL_RETRY,
        )
        if not ids:
            return ""  # No new findings; do not send an empty report.
        # Assembly uses saved findings, without another analysis or model call.
        return await start_delivery(
            PortfolioDeliveryInput(
                request.user_id,
                "summary",
                summary_id,
                f"portfolio-summary-{summary_id}",
            )
        )
