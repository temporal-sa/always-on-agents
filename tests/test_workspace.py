"""Hot pool controller and save-and-release."""

from __future__ import annotations

import asyncio
import shutil
import threading
from datetime import timedelta

import pytest
from temporalio.client import WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.exceptions import CancelledError

from always_on_agents import app
from always_on_agents.domain import PoolConfig
from always_on_agents.store import AppStore, StaleWorkspaceLeaseError
from always_on_agents.workflows.workspace import WorkspaceLeaseWorkflow, WorkspacePoolWorkflow, lease_workflow_id

from .conftest import assert_replays, eventually

FAST = PoolConfig(target_ready=2, max_vms=4, max_creates_per_window=4, rate_window_seconds=60, tick_seconds=1)


def _pool(client, settings):
    return client.get_workflow_handle_for(WorkspacePoolWorkflow.run, settings.pool_workflow_id)


async def _ready(client, settings, n):
    status = await _pool(client, settings).query(WorkspacePoolWorkflow.status)
    return status if len(status.ready) >= n else None


async def test_save_then_release_then_restore(client, settings, store, workers):
    await app.ensure_pool(client, settings, FAST)
    await eventually(lambda: _ready(client, settings, 2))

    await app.open_workspace(client, settings, "ws1", idle_timeout=timedelta(seconds=2))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("ws1"))
    await eventually(lambda: _stage(lease, "active"))
    await app.write_workspace_file(client, store, "ws1", "notes.md", "draft v1")

    first = await lease.result()  # goes idle, saves, then releases
    assert first.files_saved == 1 and first.restored_from is None
    assert len(store.ops("workspace:snapshot")) == 1

    # The released VM is wiped and returned to the ready pool.
    async def back_in_pool():
        status = await _pool(client, settings).query(WorkspacePoolWorkflow.status)
        return first.vm_id in status.ready

    await eventually(back_in_pool)
    assert not (store.vm_dir(first.vm_id) / "notes.md").exists()

    # Work returns: a new lease restores the saved files before the agent uses them.
    await app.open_workspace(client, settings, "ws1", idle_timeout=timedelta(seconds=1))
    lease2 = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("ws1"))
    info = await eventually(lambda: _stage(lease2, "active"))
    assert (store.vm_dir(info["vm_id"]) / "notes.md").read_text() == "draft v1"
    second = await lease2.result()
    assert second.restored_from == first.snapshot_id
    await assert_replays(lease)


async def test_orphaned_claim_is_reclaimed(client, settings, store, workers):
    await app.ensure_pool(client, settings, FAST)
    await app.open_workspace(client, settings, "ws2", idle_timeout=timedelta(minutes=10))
    lease = client.get_workflow_handle(lease_workflow_id("ws2"))
    info = await eventually(lambda: _stage(lease, "active"))
    await lease.terminate("simulated crash of the owner")

    async def reclaimed():
        status = await _pool(client, settings).query(WorkspacePoolWorkflow.status)
        return info["vm_id"] in status.ready

    await eventually(reclaimed)


@pytest.mark.parametrize("finish", [True, False], ids=["explicit-finish", "idle-during-write"])
async def test_save_waits_for_an_accepted_edit(client, settings, store, workers, monkeypatch, finish):
    started, resume = threading.Event(), threading.Event()
    write_file = AppStore.write_workspace_file

    def slow_write(self, *args):
        started.set()
        assert resume.wait(10), "test did not release the in-flight file write"
        return write_file(self, *args)

    monkeypatch.setattr(AppStore, "write_workspace_file", slow_write)
    await app.ensure_pool(client, settings, FAST)
    workspace = "writing" if finish else "slow-write"
    await app.open_workspace(client, settings, workspace, idle_timeout=timedelta(seconds=1))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id(workspace))
    await eventually(lambda: _stage(lease, "active"))
    write = asyncio.create_task(app.write_workspace_file(client, store, workspace, "notes.md", "accepted edit"))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        if finish:
            await lease.signal(WorkspaceLeaseWorkflow.finish)
            await eventually(lambda: _stage(lease, "saving"))
            with pytest.raises(WorkflowUpdateFailedError):
                await app.write_workspace_file(client, store, workspace, "late.md", "too late")
        else:
            await asyncio.sleep(1.2)  # The first idle deadline passes during the write.
            assert await _stage(lease, "active")
        assert store.latest_snapshot(workspace) is None
    finally:
        resume.set()
    await write
    if not finish:
        assert await _stage(lease, "active")
    result = await lease.result()
    assert result.files_saved == 1
    assert (store.snapshot_dir(workspace, result.snapshot_id) / "notes.md").read_text() == "accepted edit"
    await assert_replays(lease)


def test_a_retried_file_write_cannot_overwrite_a_later_edit(store):
    vm_id, _ = store.provision_vm("write-dedup")
    store.write_workspace_file(vm_id, "notes.md", "first", "edit-1")
    store.write_workspace_file(vm_id, "notes.md", "second", "edit-2")
    store.write_workspace_file(vm_id, "notes.md", "first", "edit-1")
    assert (store.vm_dir(vm_id) / "notes.md").read_text() == "second"


def test_revoked_generations_and_legacy_attempts_cannot_change_a_successor_workspace(store):
    vm_id, _ = store.provision_vm("fenced-provider")
    assert store.activate_workspace_lease(vm_id, "owner", "old-run")
    store.restore_workspace("files", vm_id, "old-run")
    store.write_workspace_file(vm_id, "notes.md", "old saved edit", "old-edit", "old-run")
    assert store.snapshot_workspace("files", vm_id, "good-snapshot", "old-run") == 1
    assert store.recycle_workspace_vm(vm_id, "owner", "old-run")
    assert not store.activate_workspace_lease(vm_id, "owner", "old-run")
    assert store.activate_workspace_lease(vm_id, "owner", "new-run")
    assert store.restore_workspace("files", vm_id, "new-run") == "good-snapshot"
    store.write_workspace_file(vm_id, "notes.md", "new acknowledged edit", "new-edit", "new-run")

    for stale_run in ("old-run", ""):
        with pytest.raises(StaleWorkspaceLeaseError):
            store.write_workspace_file(vm_id, "late.md", "stale", f"late-{stale_run}", stale_run)
        with pytest.raises(StaleWorkspaceLeaseError):
            store.restore_workspace("files", vm_id, stale_run)
        with pytest.raises(StaleWorkspaceLeaseError):
            store.snapshot_workspace("files", vm_id, f"stale-snapshot-{stale_run}", stale_run)
    assert not store.recycle_workspace_vm(vm_id, "owner", "old-run")
    store.wipe_vm(vm_id)  # An old untagged recycle completion is also harmless.
    assert not store.destroy_vm(vm_id)
    # A repeated restore must not wipe edits made after its first completion.
    assert store.restore_workspace("files", vm_id, "new-run") == "good-snapshot"
    assert (store.vm_dir(vm_id) / "notes.md").read_text() == "new acknowledged edit"


def test_unrestored_generation_cannot_replace_the_previous_good_snapshot(store):
    vm_id, _ = store.provision_vm("unrestored-provider")
    assert store.activate_workspace_lease(vm_id, "owner", "saved-run")
    store.write_workspace_file(vm_id, "notes.md", "retain me", "saved-edit", "saved-run")
    assert store.snapshot_workspace("files", vm_id, "prior-good", "saved-run") == 1
    assert store.recycle_workspace_vm(vm_id, "owner", "saved-run")
    assert store.activate_workspace_lease(vm_id, "owner", "unrestored-run")
    assert store.snapshot_workspace("files", vm_id, "empty-replacement", "unrestored-run") is None
    assert store.recycle_workspace_vm(vm_id, "owner", "unrestored-run", workspace_id="files", preserve_files=True)
    assert store.latest_snapshot("files") == "prior-good"
    # Cleanup can win the race before the delayed claim Activity activates.
    assert store.recycle_workspace_vm(vm_id, "owner", "not-activated-yet")
    assert not store.activate_workspace_lease(vm_id, "owner", "not-activated-yet")


def test_orphan_snapshot_is_committed_before_a_failed_vm_wipe(store, monkeypatch):
    vm_id, _ = store.provision_vm("preserve-before-wipe")
    assert store.activate_workspace_lease(vm_id, "owner", "orphaned-run")
    store.write_workspace_file(vm_id, "notes.md", "durable edit", "edit-before-wipe", "orphaned-run")
    rmtree = shutil.rmtree
    fail_once = True

    def interrupted_wipe(path, *args, **kwargs):
        nonlocal fail_once
        if path == store.vm_dir(vm_id) and fail_once:
            fail_once = False
            rmtree(path)
            raise OSError("worker stopped after wiping files")
        return rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", interrupted_wipe)
    with pytest.raises(OSError):
        store.recycle_workspace_vm(vm_id, "owner", "orphaned-run", workspace_id="files", preserve_files=True)
    saved = store.latest_snapshot("files")
    assert saved == "orphan-orphaned-run"
    assert (store.snapshot_dir("files", saved) / "notes.md").read_text() == "durable edit"
    assert not store.activate_workspace_lease(vm_id, "owner", "orphaned-run")
    assert store.recycle_workspace_vm(vm_id, "owner", "orphaned-run", workspace_id="files", preserve_files=True)
    assert (store.snapshot_dir("files", saved) / "notes.md").read_text() == "durable edit"


async def test_cancelling_a_lease_saves_acknowledged_edits_before_recycling(client, settings, store, workers):
    await app.ensure_pool(client, settings, FAST)
    await app.open_workspace(client, settings, "cancel-save", idle_timeout=timedelta(minutes=10))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("cancel-save"))
    await eventually(lambda: _stage(lease, "active"))
    await app.write_workspace_file(client, store, "cancel-save", "notes.md", "acknowledged")
    await lease.cancel()
    with pytest.raises(WorkflowFailureError) as err:
        await lease.result()
    assert isinstance(err.value.cause, CancelledError)
    saved = store.latest_snapshot("cancel-save")
    assert saved and (store.snapshot_dir("cancel-save", saved) / "notes.md").read_text() == "acknowledged"
    await assert_replays(lease)


async def test_cancelling_a_lease_waits_for_an_inflight_accepted_edit(client, settings, store, workers, monkeypatch):
    started, resume = threading.Event(), threading.Event()
    write_file = AppStore.write_workspace_file

    def slow_write(self, *args):
        started.set()
        assert resume.wait(10), "test did not release the accepted edit"
        return write_file(self, *args)

    monkeypatch.setattr(AppStore, "write_workspace_file", slow_write)
    await app.ensure_pool(client, settings, FAST)
    await app.open_workspace(client, settings, "cancel-writing", idle_timeout=timedelta(minutes=10))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("cancel-writing"))
    await eventually(lambda: _stage(lease, "active"))
    write = asyncio.create_task(app.write_workspace_file(client, store, "cancel-writing", "notes.md", "accepted"))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        await lease.cancel()
        await eventually(lambda: _stage(lease, "saving"))
        assert store.latest_snapshot("cancel-writing") is None
    finally:
        resume.set()
    await write
    with pytest.raises(WorkflowFailureError):
        await lease.result()
    saved = store.latest_snapshot("cancel-writing")
    assert saved and (store.snapshot_dir("cancel-writing", saved) / "notes.md").read_text() == "accepted"
    await assert_replays(lease)


async def test_cancel_arriving_during_snapshot_waits_for_save_and_release(
    client, settings, store, workers, monkeypatch
):
    started, resume = threading.Event(), threading.Event()
    snapshot = AppStore.snapshot_workspace

    def slow_snapshot(self, *args):
        started.set()
        assert resume.wait(10), "test did not release snapshot storage"
        return snapshot(self, *args)

    monkeypatch.setattr(AppStore, "snapshot_workspace", slow_snapshot)
    await app.ensure_pool(client, settings, FAST)
    await app.open_workspace(client, settings, "cancel-saving", idle_timeout=timedelta(minutes=10))
    lease = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("cancel-saving"))
    info = await eventually(lambda: _stage(lease, "active"))
    await app.write_workspace_file(client, store, "cancel-saving", "notes.md", "retain through cancellation")
    await lease.signal(WorkspaceLeaseWorkflow.finish)
    try:
        assert await asyncio.to_thread(started.wait, 5)
        await lease.cancel()
        await asyncio.sleep(0.2)
        assert (await lease.describe()).status.name == "RUNNING"
        assert not store.ops("vm:recycle")
    finally:
        resume.set()
    with pytest.raises(WorkflowFailureError):
        await lease.result()
    saved = store.latest_snapshot("cancel-saving")
    assert (
        saved and (store.snapshot_dir("cancel-saving", saved) / "notes.md").read_text() == "retain through cancellation"
    )

    async def recycled():
        return info["vm_id"] in (await _pool(client, settings).query(WorkspacePoolWorkflow.status)).ready

    assert await eventually(recycled)
    await assert_replays(lease)


async def test_untracked_and_unhealthy_vms_are_destroyed(client, settings, store, workers):
    await app.ensure_pool(client, settings, FAST)
    status = await eventually(lambda: _ready(client, settings, 2))
    rogue, _ = store.provision_vm("created-outside-the-pool")
    sick = status.ready[0]
    store.mark_vm_unhealthy(sick)

    async def cleaned():
        running = store.running_vms()
        now = await _pool(client, settings).query(WorkspacePoolWorkflow.status)
        return rogue not in running and sick not in running and len(now.ready) == 2

    await eventually(cleaned)


async def test_creation_is_rate_limited(client, settings, store, workers):
    config = PoolConfig(target_ready=4, max_vms=6, max_creates_per_window=2, rate_window_seconds=60, tick_seconds=1)
    await app.ensure_pool(client, settings, config)
    status = await eventually(lambda: _ready(client, settings, 2))
    assert status.creates_in_window == 2
    assert len(store.running_vms()) == 2  # target is 4, but only 2 creates per minute


async def test_controller_continues_as_new_with_its_state(client, settings, store, workers):
    config = PoolConfig(target_ready=2, max_vms=4, max_creates_per_window=4, tick_seconds=1, max_ticks_per_run=3)
    await app.ensure_pool(client, settings, config)
    first_run = (await _pool(client, settings).describe()).run_id
    before = await eventually(lambda: _ready(client, settings, 2))

    async def new_run():
        return (await _pool(client, settings).describe()).run_id != first_run

    await eventually(new_run)
    after = await _pool(client, settings).query(WorkspacePoolWorkflow.status)
    assert after.ready == before.ready  # same VMs, carried across runs
    assert len(store.running_vms()) == 2
    await assert_replays(_pool(client, settings))  # replays the open run's history so far


async def _stage(handle, wanted):
    info = await handle.query(WorkspaceLeaseWorkflow.info)
    return info if info["stage"] == wanted else None
