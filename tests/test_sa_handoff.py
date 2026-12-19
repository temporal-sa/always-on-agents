"""Walk Fernbridge's handoff through an outage, an overdue input and a real timer."""

import json
from datetime import datetime

import pytest

from always_on_agents.sa.records import Records, facts, sample, workload
from always_on_agents.workflows.sa import AccountRun, WorkloadWorkflow

from .conftest import assert_replays, eventually, running_workers


async def brief_after(handle, records, viewer, after):
    async def settled():
        view = await handle.query(WorkloadWorkflow.brief, viewer)
        if view["busy"] or datetime.fromisoformat(view["now"]) < datetime.fromisoformat(after):
            return None
        return records.render(view, viewer)

    return await eventually(settled)


async def test_covering_sa_inherits_the_work_without_a_stale_reminder(client, settings, store):
    data = sample()
    records = Records(store)
    calendar, meeting, *changes = [facts(event) for event in data["events"]]
    meeting.pop("comparison")  # Isolate handoff from the separately tested research helper.
    state = AccountRun(
        workload(data, "support"),
        settings.background_queue,
        settings.pool_workflow_id,
        demo_at=meeting["at"],
        customer="ren",
    )

    async with running_workers(client, settings):
        handle = await client.start_workflow(
            WorkloadWorkflow.run,
            state,
            id="sa-handoff",
            task_queue=settings.interactive_queue,
            start_signal="ingest",
            start_signal_args=[[calendar, meeting]],
        )
        await handle.signal(WorkloadWorkflow.ingest, [meeting])
        stopped_at = "2027-01-12T09:00:00-08:00"
        await handle.signal(WorkloadWorkflow.demo_clock, stopped_at)
        first = await brief_after(handle, records, "jordan", stopped_at)
        assert first["revision"] == 2 and len(first["actions"]) == 2
        assert first["draft"]["status"] == "pending" and not first["notifications"]
        history = await handle.fetch_history()
        assert any(e.HasField("timer_started_event_attributes") for e in history.events)

    # Temporal accepts each change before the replacement workers can see the missed deadline.
    for event in changes:
        await handle.signal(WorkloadWorkflow.ingest, [event])
    checkpoint = "2027-01-12T10:10:00-08:00"
    await handle.signal(WorkloadWorkflow.demo_clock, checkpoint)
    store.set_fault("after_sa_delivery", 1)
    async with running_workers(client, settings):
        brief = await brief_after(handle, records, "casey", checkpoint)
        assert brief["current_sa"] == "casey"
        assert brief["meeting_at"] == "2027-01-12T14:00:00-08:00"
        assert {item["id"]: item["state"] for item in brief["account"]["workloads"]} == {
            "orders": "live",
            "support": "evaluating",
        }
        assert {a["action"]: (a["owner"], a["due_at"], a["state"], a["evidence"]) for a in brief["actions"]} == {
            "provide_trace": ("ren", "2027-01-12T10:00:00-08:00", "fulfilled", "mail/trace-1"),
            "compare_retries": ("lee", "2027-01-12T12:00:00-08:00", "open", "opine/discovery-1"),
        }
        assert not brief["proposals"]
        assert "turn-level Activity" in brief["recommendation"]
        assert "RESTRICTED_FIXTURE" not in json.dumps(brief)
        assert "architecture" in {f["id"] for f in brief["files"]}
        assert brief["draft"]["author"] == "casey" and brief["draft"]["status"] == "pending"
        assert brief["draft"]["recipient"] == "ren"
        assert sorted((n["kind"], n["recipient"], n["status"]) for n in brief["notifications"]) == [
            ("ae_request", "taylor", "sent"),
            ("sa_alert", "casey", "sent"),
        ]
        jordan = await handle.query(WorkloadWorkflow.brief, "jordan")
        assert not jordan["notifications"] and not jordan["draft"]

        # Advance close to noon, then let Temporal fire the timer with no further Signal.
        await handle.signal(WorkloadWorkflow.demo_clock, "2027-01-12T11:59:58-08:00")
        noon = await brief_after(handle, records, "casey", "2027-01-12T12:00:00-08:00")
        assert len(noon["notifications"]) == 3
        await handle.signal(WorkloadWorkflow.ingest, [meeting, *changes])
        checkpoint = "2027-01-12T12:05:00-08:00"
        await handle.signal(WorkloadWorkflow.demo_clock, checkpoint)
        after = await brief_after(handle, records, "casey", checkpoint)
        assert after["notifications"] == noon["notifications"]
        assert after["draft"]["status"] == "pending"
        assert all(item["status"] == "sent" for item in after["notifications"])
        # Check the provider independently, including recipients hidden from Casey's view.
        saved = [records.read(path.name) for path in records.folder.iterdir()]
        receipts = [r for r in saved if r.get("workflow_id") == handle.id]
        assert all(r["channel"] == "private" for r in receipts)
        assert sorted((r["kind"], r["recipient"]) for r in receipts) == [
            ("ae_request", "taylor"),
            ("sa_alert", "casey"),
            ("task_reminder", "lee"),
        ]
        history = await handle.fetch_history()
        assert any(e.HasField("timer_fired_event_attributes") for e in history.events)
        raw_history = b"".join(e.SerializeToString() for e in history.events)
        assert data["events"][1]["statements"][0]["text"].encode() not in raw_history
        assert after["draft"]["body"].splitlines()[0].encode() not in raw_history
    await assert_replays(handle)


@pytest.mark.parametrize("role_changed", [False, True], ids=["same-owner", "role-change"])
async def test_revised_opine_deadline_rechecks_the_owner_at_three(client, settings, store, workers, role_changed):
    data = sample()
    records = Records(store)
    meeting = facts(data["events"][1])
    action = next(a for a in meeting["actions"] if a["id"] == "compare_retries")
    meeting.update(actions=[action], comparison=False)
    morning = "2027-01-12T11:00:00-08:00"
    noon = "2027-01-12T12:00:00-08:00"
    three = "2027-01-12T15:00:00-08:00"
    state = AccountRun(workload(data, "support"), settings.background_queue, settings.pool_workflow_id, demo_at=morning)
    handle = await client.start_workflow(
        WorkloadWorkflow.run,
        state,
        id=f"sa-deadline-{settings.interactive_queue}",
        task_queue=settings.interactive_queue,
        start_signal="ingest",
        start_signal_args=[[meeting]],
    )
    initial = await brief_after(handle, records, "jordan", morning)
    assert initial["actions"][0]["due_at"] == noon
    postponed = meeting | {"revision": 2, "at": morning, "actions": [action | {"due_at": three}]}
    await handle.signal(WorkloadWorkflow.ingest, [postponed])
    await handle.signal(WorkloadWorkflow.demo_clock, noon)
    revised = await brief_after(handle, records, "jordan", noon)
    assert revised["actions"][0]["due_at"] == three
    assert not revised["notifications"] and not list(records.folder.glob("*"))

    if role_changed:
        change = {
            "source": "team_roster",
            "kind": "person",
            "id": "lee",
            "revision": 1,
            "at": noon,
            "internal": True,
            "role": "account_executive",
        }
        await handle.signal(WorkloadWorkflow.ingest, [change])

    # Let Temporal fire the rescheduled timer with no further input.
    await handle.signal(WorkloadWorkflow.demo_clock, "2027-01-12T14:59:59-08:00")
    final = await brief_after(handle, records, "jordan", three)
    (notice,) = final["notifications"]
    assert (notice["kind"], notice["recipient"]) == ("task_reminder", "lee")
    receipts = [records.read(path.name) for path in records.folder.glob("*")]
    if role_changed:
        assert notice["status"] == "held" and "role changed" in notice["reason"]
        assert not receipts
    else:
        assert notice["status"] == "sent"
        assert [r["key"] for r in receipts] == [notice["key"]]
    history = await handle.fetch_history()
    assert any(e.HasField("timer_fired_event_attributes") for e in history.events)
    await assert_replays(handle)
