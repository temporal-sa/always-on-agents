"""Exercise the article example against Temporal, including independent delivery."""

from __future__ import annotations

import asyncio
import threading
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ApplicationError, CancelledError

from always_on_agents import app, scheduling
from always_on_agents.agent.portfolio import alert_message_id, example_snapshot
from always_on_agents.domain import PoolConfig
from always_on_agents.store import AppStore, StaleWorkspaceLeaseError
from always_on_agents.workflows.portfolio import PortfolioCheckWorkflow
from always_on_agents.workflows.workspace import WorkspaceLeaseWorkflow, lease_workflow_id

from .conftest import assert_replays, eventually, running_workers
from .fake_model import FakeModel
from .test_workspace import FAST


async def _check(client, settings, name="check-1", user="alice"):
    return await app.start_portfolio_check(client, settings, user, name)


@pytest.mark.parametrize("submit", [app.start_portfolio_check, app.start_portfolio_summary])
async def test_portfolio_retries_recover_only_matching_requests(client, settings, submit):
    request_id = f"recover-{submit.__name__}"
    first = await submit(client, settings, "alice", request_id)
    original = (await first.describe()).run_id

    # A client can lose the start response before a Worker even picks up the work.
    retry = await submit(client, settings, "alice", request_id)
    assert (await retry.describe()).run_id == original
    with pytest.raises(ValueError, match="different request"):
        await submit(client, settings, "bob", request_id)

    async with running_workers(client, settings):
        result = await first.result()

    closed = await submit(client, settings, "alice", request_id)
    assert (await closed.describe()).run_id == original
    assert await closed.result() == result
    with pytest.raises(ValueError, match="different request"):
        await submit(client, settings, "bob", request_id)
    with pytest.raises(ValueError, match="different request"):
        await app.start_turn(client, settings, "alice", request_id)


async def test_routine_findings_wait_for_a_report_and_files_survive(client, settings, store, workers):
    await app.ensure_pool(client, settings, FAST)
    first = await _check(client, settings)
    result = await first.result()
    assert result.urgency == "routine" and result.delivery_workflow_id == ""
    assert store.outbox("alice") == []
    assert len(store.ops("portfolio:model")) == 1

    # A second check restores the first check's three files and saves three more.
    second = await _check(client, settings, "check-2")
    await second.result()
    snapshots = store.ops("workspace:snapshot")
    assert [s["detail"] for s in snapshots] == ["3 files", "6 files"]
    assert store.ops("workspace:restore")[-1]["detail"] != "fresh"

    report = await app.start_portfolio_summary(client, settings, "alice", "morning-1")
    delivery_id = await report.result()
    await client.get_workflow_handle(delivery_id).result()
    messages = store.outbox("alice")
    assert len(messages) == 1 and "Since the last report" in messages[0]["body"]
    assert messages[0]["body"].count("## Since") == 1  # repeated feed event summarized once
    assert len(store.ops("portfolio:model")) == 2  # report assembly did not rerun analysis
    assert (await (await app.start_portfolio_summary(client, settings, "alice", "morning-2")).result()) == ""
    await assert_replays(first)
    await assert_replays(second)
    await assert_replays(report)


async def test_delivery_survives_parent_completion_and_worker_restart(client, settings, store):
    store.set_portfolio_source("alice", example_snapshot("urgent"))
    store.set_fault("deliver", 2)
    async with running_workers(client, settings):
        await app.ensure_pool(client, settings, FAST)
        check = await _check(client, settings, "urgent-1")
        result = await check.result()
        assert result.urgency == "urgent"

        async def delivery_failed():
            return store.ops("portfolio:delivery_attempt")

        await eventually(delivery_failed)
        assert store.outbox("alice") == []
        assert len(store.ops("portfolio:model")) == 1
    async with running_workers(client, settings):
        delivery = client.get_workflow_handle(result.delivery_workflow_id)
        await asyncio.wait_for(delivery.result(), 20)
        assert len(store.outbox("alice")) == 1
        assert [o["attempt"] for o in store.ops("portfolio:delivery_attempt")] == [1, 2, 3]
        assert len(store.ops("portfolio:model")) == 1
        # A new check of the same feed event reuses the independent delivery job.
        repeat = await _check(client, settings, "urgent-2")
        assert (await repeat.result()).delivery_workflow_id == result.delivery_workflow_id
        assert len(store.outbox("alice")) == 1
        report = await app.start_portfolio_summary(client, settings, "alice", "after-alert")
        await client.get_workflow_handle(await report.result()).result()
        assert "Already alerted" in store.outbox("alice")[-1]["body"]
        await assert_replays(check)
        await assert_replays(repeat)
        await assert_replays(delivery)


async def test_unrecorded_delivery_completion_is_deduplicated(client, settings, store, workers):
    user = "commit-user"
    store.set_portfolio_source(user, example_snapshot("urgent"))
    store.set_fault("after_delivery", 1)
    check = await _check(client, settings, "commit-before-crash", user)
    result = await check.result()
    await client.get_workflow_handle(result.delivery_workflow_id).result()
    assert len(store.outbox(user)) == 1
    assert len(store.ops("portfolio:delivery_attempt")) == 2
    assert len(store.ops("portfolio:model")) == 1


async def test_finding_write_retry_does_not_repeat_model(client, settings, store, workers):
    store.set_fault("save_finding", 2)
    check = await _check(client, settings, "write-retry")
    await check.result()
    assert len(store.ops("portfolio:model")) == 1
    assert store.ops("portfolio:save")[0]["attempt"] == 3
    await assert_replays(check)


async def test_urgent_delivery_does_not_wait_for_snapshot_recovery(client, settings, store, workers):
    user = "snapshot-user"
    store.set_portfolio_source(user, example_snapshot("urgent"))
    store.set_fault("snapshot_workspace", 100)
    check = await _check(client, settings, "snapshot-outage", user)

    async def alert_delivered():
        return store.outbox(user)

    assert len(await eventually(alert_delivered)) == 1
    assert (await check.query(PortfolioCheckWorkflow.progress))["stage"] == "saving files"
    assert store.ops("workspace:snapshot") == []
    store.clear_faults()
    await check.result()
    assert len(store.ops("portfolio:model")) == 1
    assert len(store.ops("workspace:snapshot")) == 1
    await assert_replays(check)


def test_morning_delivery_suppresses_a_late_alert_and_pins_coverage(store):
    context = {"snapshot": example_snapshot("urgent")}
    store.pin_portfolio_check("c1", "alice", context)
    store.save_portfolio_finding(
        "c1", {"headline": "ALFA fell", "summary": "A synthetic finding.", "urgency": "urgent", "symbols": ["ALFA"]}
    )
    assert store.prepare_portfolio_summary("abandoned", "alice") == ["c1"]
    assert store.prepare_portfolio_summary("s1", "alice") == ["c1"]
    # A later finding must remain pending, even on a retry of report preparation.
    store.pin_portfolio_check("c2", "alice", {"snapshot": example_snapshot()})
    store.save_portfolio_finding(
        "c2", {"headline": "Routine", "summary": "A later check.", "urgency": "routine", "symbols": ["BETA"]}
    )
    assert store.prepare_portfolio_summary("s1", "alice") == ["c1"]
    assert store.deliver_portfolio("alice", "summary", "s1", "portfolio-summary-s1")
    assert not store.deliver_portfolio("alice", "summary", "abandoned", "portfolio-summary-abandoned")
    assert not store.deliver_portfolio("alice", "alert", "c1", alert_message_id("alice", context["snapshot"]))
    assert store.prepare_portfolio_summary("s2", "alice") == ["c2"]
    assert len(store.outbox("alice")) == 1


class GatedModel(FakeModel):
    def __init__(self):
        super().__init__()
        self.started, self.release = asyncio.Event(), asyncio.Event()

    async def complete(self, request):
        if request.purpose == "portfolio":
            self.started.set()
            await self.release.wait()
        return await super().complete(request)


async def test_concurrent_checks_wait_for_exclusive_workspace_ownership(client, settings, store):
    model = GatedModel()
    async with running_workers(client, settings, model):
        await app.ensure_pool(client, settings, FAST)
        first = await _check(client, settings, "owner-1")
        await asyncio.wait_for(model.started.wait(), 10)
        second = await _check(client, settings, "owner-2")

        async def waiting():
            desc = await second.describe()
            retried = any(
                a.activity_type.name == "claim_vm" and a.attempt >= 2 for a in desc.raw_description.pending_activities
            )
            progress = await second.query(PortfolioCheckWorkflow.progress)
            return progress if retried and progress["stage"] == "claiming workspace" else None

        assert (await eventually(waiting))["vm_id"] is None
        assert len(store.ops("portfolio:prepare")) == 1
        model.release.set()
        await asyncio.gather(first.result(), second.result())
        assert store.ops("workspace:snapshot")[-1]["detail"] == "6 files"
        await assert_replays(second)


class FailingModel(FakeModel):
    async def complete(self, request):
        raise ApplicationError("provider refused the request", non_retryable=True)


async def test_failed_analysis_still_saves_files_and_releases_workspace(client, settings, store):
    async with running_workers(client, settings, FailingModel()):
        await app.ensure_pool(client, settings, FAST)
        check = await _check(client, settings, "failed-analysis")
        with pytest.raises(WorkflowFailureError):
            await check.result()
        assert store.ops("workspace:snapshot")[0]["detail"] == "2 files"
        assert not store.outbox("alice")
        assert store.portfolio_checks("alice")[0]["finding"] is None
        await assert_replays(check)


async def test_cancelled_analysis_saves_files_before_releasing(client, settings, store):
    model = GatedModel()
    async with running_workers(client, settings, model):
        await app.ensure_pool(client, settings, FAST)
        check = await _check(client, settings, "cancel-analysis")
        await asyncio.wait_for(model.started.wait(), 10)
        await check.cancel()
        with pytest.raises(WorkflowFailureError) as err:
            await check.result()
        assert isinstance(err.value.cause, CancelledError)
        assert store.ops("workspace:snapshot")[0]["detail"] == "2 files"
        assert store.outbox("alice") == []
        await assert_replays(check)


async def test_cancelling_during_prepare_waits_for_file_effects_before_saving(
    client, settings, store, workers, monkeypatch
):
    started, resume = threading.Event(), threading.Event()
    pin_check = AppStore.pin_portfolio_check

    def paused_prepare(self, *args):
        check = pin_check(self, *args)
        started.set()
        assert resume.wait(10), "test did not release portfolio preparation"
        return check

    monkeypatch.setattr(AppStore, "pin_portfolio_check", paused_prepare)
    await app.ensure_pool(client, settings, FAST)
    check = await _check(client, settings, "cancel-during-prepare")
    try:
        assert await asyncio.to_thread(started.wait, 5)
        await check.cancel()
        await asyncio.sleep(0.2)
        assert store.ops("workspace:snapshot") == []
        assert store.ops("vm:recycle") == []
    finally:
        resume.set()
    with pytest.raises(WorkflowFailureError) as err:
        await check.result()
    assert isinstance(err.value.cause, CancelledError)
    assert store.ops("workspace:snapshot")[0]["detail"] == "2 files"
    assert store.outbox("alice") == []
    await assert_replays(check)


async def test_terminated_prepare_cannot_write_into_a_reassigned_vm(client, settings, store, workers, monkeypatch):
    started, resume, fenced = threading.Event(), threading.Event(), threading.Event()
    pin_check, write_files = AppStore.pin_portfolio_check, AppStore.write_workspace_files
    check_id = "terminated-during-prepare"

    def paused_prepare(self, *args):
        check = pin_check(self, *args)
        if args[0] == check_id:
            started.set()
            assert resume.wait(15), "test did not release the terminated attempt"
        return check

    def observed_write(self, vm_id, files, operation_id, owner_run_id=""):
        try:
            return write_files(self, vm_id, files, operation_id, owner_run_id)
        except StaleWorkspaceLeaseError:
            if operation_id.endswith(check_id):
                fenced.set()
            raise

    monkeypatch.setattr(AppStore, "pin_portfolio_check", paused_prepare)
    monkeypatch.setattr(AppStore, "write_workspace_files", observed_write)
    await app.ensure_pool(
        client, settings, PoolConfig(target_ready=1, max_vms=1, max_creates_per_window=1, tick_seconds=1)
    )
    check = await _check(client, settings, check_id)
    try:
        assert await asyncio.to_thread(started.wait, 5)
        vm_id = (await check.query(PortfolioCheckWorkflow.progress))["vm_id"]
        await check.terminate("simulate termination while provider code is still running")
        await app.open_workspace(client, settings, "successor", idle_timeout=timedelta(minutes=10))
        fresh = client.get_workflow_handle_for(WorkspaceLeaseWorkflow.run, lease_workflow_id("successor"))

        async def active_successor():
            info = await fresh.query(WorkspaceLeaseWorkflow.info)
            return info if info["stage"] == "active" else None

        assert (await eventually(active_successor))["vm_id"] == vm_id
        await app.write_workspace_file(client, store, "successor", "new.txt", "successor data")
    finally:
        resume.set()
    assert await asyncio.to_thread(fenced.wait, 5)
    assert {p.name for p in store.vm_dir(vm_id).iterdir()} == {"new.txt"}
    assert (store.vm_dir(vm_id) / "new.txt").read_text() == "successor data"
    await fresh.signal(WorkspaceLeaseWorkflow.finish)
    await fresh.result()
    await assert_replays(fresh)


async def test_two_schedules_have_independent_policies_and_are_editable(client, settings, store, workers):
    ids = await scheduling.set_portfolio_schedules(
        client,
        "scheduled",
        task_queue=settings.scheduled_queue,
        pool_workflow_id=settings.pool_workflow_id,
        at="07:30",
        time_zone="America/Los_Angeles",
    )
    schedules = await scheduling.describe_portfolio_schedules(client, "scheduled")
    assert len(ids) == 2 and all(s["overlap"] == "SKIP" for s in schedules)
    assert [s["catchup_seconds"] for s in schedules] == [300, 21600]
    assert schedules[1]["when"] == "Daily at 07:30"
    await app.ensure_pool(client, settings, FAST)
    # The Schedule carries the user ID. Each occurrence reads the current feed.
    latest = {**example_snapshot(), "snapshot_id": "after-schedule-creation"}
    store.set_portfolio_source("scheduled", latest)
    await client.get_schedule_handle(ids[0]).trigger()

    async def finding_saved():
        checks = store.portfolio_checks("scheduled")
        return checks if checks and checks[0]["finding"] else None

    checks = await eventually(finding_saved)
    assert checks[0]["context"]["snapshot"] == latest
    await client.get_schedule_handle(ids[1]).trigger()

    async def delivered():
        return store.outbox("scheduled")

    assert len(await eventually(delivered)) == 1
    await scheduling.set_portfolio_schedules(
        client,
        "scheduled",
        task_queue=settings.scheduled_queue,
        pool_workflow_id=settings.pool_workflow_id,
        at="08:15",
        time_zone="Europe/Berlin",
    )
    assert (await scheduling.describe_portfolio_schedules(client, "scheduled"))[1]["time_zone"] == "Europe/Berlin"
    await scheduling.cancel_portfolio_schedules(client, "scheduled")
    assert await scheduling.describe_portfolio_schedules(client, "scheduled") == []


async def test_due_time_requires_a_zone_and_normalizes_ids_without_truncation():
    client = AsyncMock(spec=Client)
    with pytest.raises(ValueError, match="timezone"):
        await scheduling.schedule_briefing_at(client, "alice", datetime(2027, 1, 1))
    due = datetime(2027, 1, 1, 7, 0, 12, 123456, tzinfo=UTC)
    await scheduling.schedule_briefing_at(client, "alice", due)
    first = client.start_activity.call_args.kwargs["id"]
    await scheduling.schedule_briefing_at(client, "alice", due.astimezone(ZoneInfo("America/Los_Angeles")))
    assert client.start_activity.call_args.kwargs["id"] == first
    await scheduling.schedule_briefing_at(client, "alice", due + timedelta(seconds=1))
    assert client.start_activity.call_args.kwargs["id"] != first
