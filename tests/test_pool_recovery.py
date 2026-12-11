"""Pool retries do not retain abandoned waiters or confuse successive owner runs."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError

from always_on_agents import app
from always_on_agents.activities.workspace import WorkspaceActivities
from always_on_agents.domain import LeaseInput, OrphanCheck, OrphanReport, PoolConfig, ReleaseRequest
from always_on_agents.workflows.workspace import WorkspaceLeaseWorkflow, WorkspacePoolWorkflow, lease_workflow_id

from .conftest import assert_replays, eventually, running_workers


async def _active(handle):
    info = await handle.query(WorkspaceLeaseWorkflow.info)
    return info if info["stage"] == "active" else None


async def _claim_retrying(handle):
    desc = await handle.describe()
    return any(a.activity_type.name == "claim_vm" and a.attempt >= 2 for a in desc.raw_description.pending_activities)


async def test_cancelled_waiter_cannot_block_other_claims_or_pool_rollover(client, settings, store, workers):
    config = PoolConfig(target_ready=2, max_vms=4, max_creates_per_window=4, tick_seconds=1, max_ticks_per_run=3)
    await app.ensure_pool(client, settings, config)
    await app.open_workspace(client, settings, "occupied", idle_timeout=timedelta(minutes=10))
    first = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("occupied"))
    await eventually(lambda: _active(first))

    blocked = await client.start_workflow(
        WorkspaceLeaseWorkflow.run,
        LeaseInput("occupied", idle_timeout_seconds=600, pool_workflow_id=settings.pool_workflow_id),
        id="cancelled-waiter-" + settings.pool_workflow_id,
        task_queue=settings.background_queue,
    )

    await eventually(lambda: _claim_retrying(blocked))
    pool = client.get_workflow_handle_for(WorkspacePoolWorkflow.run, settings.pool_workflow_id)
    run_before = (await pool.describe()).run_id
    await blocked.cancel()
    with pytest.raises(WorkflowFailureError):
        await asyncio.wait_for(blocked.result(), 10)

    await app.open_workspace(client, settings, "independent", idle_timeout=timedelta(minutes=10))
    independent = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("independent"))
    await eventually(lambda: _active(independent))

    async def rolled_over():
        return (await pool.describe()).run_id != run_before

    await eventually(rolled_over)
    assert (await pool.query(WorkspacePoolWorkflow.status)).waiting_claims == 0
    await first.signal(WorkspaceLeaseWorkflow.finish)
    await independent.signal(WorkspaceLeaseWorkflow.finish)
    await asyncio.gather(first.result(), independent.result())
    await assert_replays(pool)
    await assert_replays(blocked)


async def test_demand_starts_a_cold_pool_without_a_retained_claim_handler(client, settings, store, workers):
    config = PoolConfig(target_ready=0, max_vms=1, max_creates_per_window=1, tick_seconds=1, max_ticks_per_run=3)
    await app.ensure_pool(client, settings, config)
    await app.open_workspace(client, settings, "cold-start", idle_timeout=timedelta(minutes=10))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("cold-start"))
    await eventually(lambda: _active(lease))
    assert len(store.running_vms()) == 1
    await lease.signal(WorkspaceLeaseWorkflow.finish)
    await lease.result()
    await assert_replays(lease)


async def test_orphan_check_and_late_release_stay_bound_to_the_original_owner_run(client, settings, store, monkeypatch):
    original = WorkspaceActivities.find_orphans
    sampled, resume = asyncio.Event(), asyncio.Event()
    old_run = ""

    @activity.defn(name="find_orphans")
    async def hold_old_check(self, request: OrphanCheck) -> OrphanReport:
        if old_run and old_run in request.owner_run_ids.values() and not sampled.is_set():
            sampled.set()
            await resume.wait()
        return await original(self, request)

    monkeypatch.setattr(WorkspaceActivities, "find_orphans", hold_old_check)
    async with running_workers(client, settings):
        await app.ensure_pool(
            client, settings, PoolConfig(target_ready=1, max_vms=1, max_creates_per_window=1, tick_seconds=1)
        )
        await app.open_workspace(client, settings, "reopened", idle_timeout=timedelta(minutes=10))
        first = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("reopened"))
        first_info = await eventually(lambda: _active(first))
        old_run = (await first.describe()).run_id
        await app.write_workspace_file(client, store, "reopened", "notes.md", "old acknowledged edit")
        try:
            await asyncio.wait_for(sampled.wait(), 5)
            await first.terminate("owner terminated while the pool checks its generation")
            await app.open_workspace(client, settings, "reopened", idle_timeout=timedelta(minutes=10))
            fresh = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("reopened"))
            assert (await fresh.describe()).run_id != old_run
            # An owner with the same Workflow ID but a fresh Run ID must wait
            # for the old generation's preserved files and reclamation.
            await eventually(lambda: _claim_retrying(fresh))
            assert (await fresh.query(WorkspaceLeaseWorkflow.info))["vm_id"] is None
        finally:
            resume.set()
        fresh_info = await eventually(lambda: _active(fresh))
        assert fresh_info["vm_id"] == first_info["vm_id"]
        assert (store.vm_dir(fresh_info["vm_id"]) / "notes.md").read_text() == "old acknowledged edit"
        await app.write_workspace_file(client, store, "reopened", "notes.md", "fresh acknowledged edit")
        pool = client.get_workflow_handle_for(WorkspacePoolWorkflow.run, settings.pool_workflow_id)
        await pool.signal(
            WorkspacePoolWorkflow.release,
            ReleaseRequest("reopened", first_info["vm_id"], lease_workflow_id("reopened"), old_run),
        )
        await asyncio.sleep(1.2)
        assert (store.vm_dir(fresh_info["vm_id"]) / "notes.md").read_text() == "fresh acknowledged edit"
        assert fresh_info["vm_id"] in (await pool.query(WorkspacePoolWorkflow.status)).claimed
        await fresh.signal(WorkspaceLeaseWorkflow.finish)
        await fresh.result()
        await assert_replays(pool)
        await assert_replays(fresh)
