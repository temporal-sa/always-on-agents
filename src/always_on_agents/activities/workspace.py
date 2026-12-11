"""Activities for the workspace control plane.

Temporal coordinates these operations; the application still calls the compute
and storage APIs. Here the "provider" is the fake one in ``store.py``.
"""

from __future__ import annotations

import asyncio

from temporalio import activity
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from ..domain import (
    ClaimRequest,
    OrphanCheck,
    OrphanReport,
    ProvisionRequest,
    RecycleRequest,
    RestoreRequest,
    SnapshotRequest,
    SnapshotResult,
)
from ..store import AppStore


class WorkspaceActivities:
    def __init__(self, store: AppStore, temporal: Client, pool_workflow_id: str) -> None:
        self._store = store
        self._temporal = temporal
        self._pool_workflow_id = pool_workflow_id

    # -- compute provider ---------------------------------------------------

    @activity.defn
    def provision_vm(self, request: ProvisionRequest) -> str:
        self._store.maybe_fail("provision_vm")
        vm_id, created = self._store.provision_vm(request.request_id)
        self._store.log_op("vm:provision", vm_id, activity.info().attempt, "created" if created else "existing")
        return vm_id

    @activity.defn
    def check_vm_health(self, vm_ids: list[str]) -> list[str]:
        """Return the VMs that failed their health check."""
        return [vm_id for vm_id in vm_ids if not self._store.vm_healthy(vm_id)]

    @activity.defn
    def destroy_vm(self, vm_id: str) -> bool:
        destroyed = self._store.destroy_vm(vm_id)
        self._store.log_op("vm:destroy", vm_id, activity.info().attempt, "destroyed" if destroyed else "in use")
        return destroyed

    @activity.defn
    def recycle_vm(self, request: str | RecycleRequest) -> bool:
        """Wipe a released VM so the next workspace starts clean."""
        if isinstance(request, str):
            vm_id = request
            self._store.wipe_vm(vm_id)
            recycled = True
        else:
            vm_id = request.vm_id
            recycled = self._store.recycle_workspace_vm(
                vm_id,
                request.owner_workflow_id,
                request.owner_run_id,
                workspace_id=request.workspace_id,
                preserve_files=request.preserve_files,
            )
        self._store.log_op("vm:recycle" if recycled else "vm:recycle_blocked", vm_id, activity.info().attempt)
        return recycled

    @activity.defn
    async def find_orphans(self, check: OrphanCheck) -> OrphanReport:
        """Find claims whose owner is gone, and VMs the pool never recorded.

        The second case covers a controller that crashed between the provider
        creating a VM and the pool recording it.
        """
        orphaned = []
        for vm_id, owner in check.claims.items():
            try:
                desc = await self._temporal.get_workflow_handle(
                    owner, run_id=check.owner_run_ids.get(vm_id) or None
                ).describe()
                if desc.status != WorkflowExecutionStatus.RUNNING:
                    orphaned.append(vm_id)
            except RPCError as err:
                if err.status == RPCStatusCode.NOT_FOUND:
                    orphaned.append(vm_id)
                else:
                    raise
        running = set(await asyncio.to_thread(self._store.running_vms))
        unknown = sorted(running - set(check.known_vm_ids))
        return OrphanReport(orphaned_claims=orphaned, unknown_vms=unknown)

    # -- used by a workspace lease -----------------------------------------

    @activity.defn
    def write_workspace_file(self, vm_id: str, name: str, text: str, operation_id: str, owner_run_id: str = "") -> str:
        path = self._store.write_workspace_file(vm_id, name, text, operation_id, owner_run_id)
        self._store.log_op("workspace:write", operation_id, activity.info().attempt, name)
        return path

    @activity.defn
    async def claim_vm(self, request: ClaimRequest) -> str:
        """Try a short pool Update; Temporal retries busy claims without a retained waiter."""
        pool = self._temporal.get_workflow_handle(request.pool_workflow_id or self._pool_workflow_id)
        if not request.owner_run_id:
            return await pool.execute_update("claim", request, result_type=str)
        vm_id = await pool.execute_update("try_claim", request, result_type=str | None)
        if vm_id is None:
            raise ApplicationError("The workspace or pool is busy; retry this claim.", type="WorkspaceBusy")
        active = await asyncio.to_thread(
            self._store.activate_workspace_lease, vm_id, request.owner_workflow_id, request.owner_run_id
        )
        if not active:
            raise ApplicationError(
                "This workspace owner has already been released.", type="StaleWorkspaceLease", non_retryable=True
            )
        return vm_id

    @activity.defn
    def snapshot_workspace(self, request: SnapshotRequest) -> SnapshotResult:
        self._store.maybe_fail("snapshot_workspace")
        files = self._store.snapshot_workspace(
            request.workspace_id, request.vm_id, request.snapshot_id, request.owner_run_id
        )
        if files is None:
            self._store.log_op(
                "workspace:snapshot_skipped", request.snapshot_id, activity.info().attempt, "not materialized"
            )
            return SnapshotResult("", 0)
        self._store.log_op("workspace:snapshot", request.snapshot_id, activity.info().attempt, f"{files} files")
        return SnapshotResult(request.snapshot_id, files)

    @activity.defn
    def restore_workspace(self, request: RestoreRequest) -> str | None:
        snapshot_id = self._store.restore_workspace(request.workspace_id, request.vm_id, request.owner_run_id)
        self._store.log_op("workspace:restore", request.workspace_id, activity.info().attempt, snapshot_id or "fresh")
        return snapshot_id
