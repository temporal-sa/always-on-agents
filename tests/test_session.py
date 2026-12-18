"""Sessions: accept vs. finish, approvals with deadlines, reconnecting."""

from __future__ import annotations

import asyncio
import threading
from datetime import timedelta

import pytest
from temporalio.client import ActivityExecutionStatus, WorkflowUpdateFailedError
from temporalio.service import RPCError

from always_on_agents import app, scheduling
from always_on_agents.activities import agent as agent_activities
from always_on_agents.domain import ResearchOutcome, WakeUp
from always_on_agents.store import AppStore, InjectedFault

from .conftest import assert_replays, eventually, running_workers
from .fake_model import FakeModel

SHARE = "Please share my report with bob@example.com"


async def _pending_approval(client, session_id):
    status = await app.session_status(client, session_id)
    return status.pending_approvals[0] if status.pending_approvals else None


async def _event(client, session_id, kind, after=0):
    events = await app.session_events(client, session_id, after)
    return next((e for e in events if e.kind == kind), None)


async def test_approval_survives_restart_and_executes_once(client, settings, store):
    store.upsert_report("r1", "alice", "Weekly briefing", "# Weekly briefing")
    async with running_workers(client, settings):
        await app.start_session(client, settings, "s1", "alice")
        accepted = await app.send_session_message(client, "s1", "m1", SHARE)
        assert accepted.disposition == "started"
        approval = await eventually(lambda: _pending_approval(client, "s1"))
        assert approval.tool == "share_report" and approval.input["recipient"] == "bob@example.com"

    # Workers restart while approval is pending; the client is "disconnected".
    async with running_workers(client, settings):
        # Reconnect: read events from the start, find the approval request.
        requested = await _event(client, "s1", "approval_requested")
        assert requested.data["approval_id"] == approval.approval_id
        assert await app.decide_approval(client, "s1", approval.approval_id, approval.digest, True) == "approved"
        reply = await eventually(lambda: _event(client, "s1", "assistant"))
        assert "shared" in reply.text

        # The same approval can't be used twice.
        with pytest.raises(WorkflowUpdateFailedError):
            await app.decide_approval(client, "s1", approval.approval_id, approval.digest, True)

    shares = [m for m in store.outbox("alice") if m["channel"] == "share:bob@example.com"]
    assert len(shares) == 1


async def test_approval_must_match_what_was_shown(client, settings, store, workers):
    store.upsert_report("r1", "bob", "Weekly briefing", "# Weekly briefing")
    await app.start_session(client, settings, "s2", "bob")
    await app.send_session_message(client, "s2", "m1", SHARE)
    approval = await eventually(lambda: _pending_approval(client, "s2"))
    with pytest.raises(WorkflowUpdateFailedError):
        await app.decide_approval(client, "s2", approval.approval_id, "not-the-digest", True)
    assert await app.decide_approval(client, "s2", approval.approval_id, approval.digest, False) == "denied"
    reply = await eventually(lambda: _event(client, "s2", "assistant"))
    assert "did not share" in reply.text
    assert store.outbox("bob") == []


async def test_expired_approval_triggers_cleanup(client, settings, store, workers):
    store.upsert_report("r1", "carol", "Weekly briefing", "# Weekly briefing")
    await app.start_session(client, settings, "s3", "carol", approval_timeout=timedelta(seconds=2))
    await app.send_session_message(client, "s3", "m1", SHARE)
    assert await eventually(lambda: _event(client, "s3", "approval_expired"))
    reply = await eventually(lambda: _event(client, "s3", "assistant"))
    assert "did not share" in reply.text
    outbox = store.outbox("carol")
    assert len(outbox) == 1 and "expired" in outbox[0]["body"]  # the cleanup notice, not a share


async def test_messages_join_or_queue_while_a_turn_runs(client, settings, store, workers):
    store.upsert_report("r1", "dave", "Weekly briefing", "# Weekly briefing")
    await app.start_session(client, settings, "s4", "dave")
    await app.send_session_message(client, "s4", "m1", SHARE)
    approval = await eventually(lambda: _pending_approval(client, "s4"))

    # The turn is waiting on approval, so it is still running.
    assert (
        await app.send_session_message(client, "s4", "m2", "also, keep it short", mode="auto")
    ).disposition == "joined"
    assert (
        await app.send_session_message(client, "s4", "m3", "what is next week?", mode="queue")
    ).disposition == "queued"
    assert (
        await app.send_session_message(client, "s4", "m3", "what is next week?", mode="queue")
    ).disposition == "queued"

    await app.decide_approval(client, "s4", approval.approval_id, approval.digest, True)

    async def two_replies():
        events = await app.session_events(client, "s4")
        replies = [e.text for e in events if e.kind == "assistant"]
        return replies if len(replies) >= 2 else None

    replies = await eventually(two_replies)
    assert "shared" in replies[0]
    assert "what is next week?" in replies[1]


async def test_session_closes_and_replays(client, settings, store, workers):
    await app.start_session(client, settings, "s5", "erin")
    await app.send_session_message(client, "s5", "m1", "hello")
    await eventually(lambda: _event(client, "s5", "assistant"))
    handle = app.session_handle(client, "s5")
    await handle.signal("close")
    assert await handle.result() == "closed"
    with pytest.raises((WorkflowUpdateFailedError, RPCError)):  # closed, then completed
        await app.send_session_message(client, "s5", "m2", "anyone there?")
    await assert_replays(handle)


async def test_joined_preferences_are_remembered_once_even_before_approval(client, settings, store, workers):
    user_id, session_id = "joined-memory", "joined-memory"
    store.upsert_report("joined-report", user_id, "Weekly briefing", "# Weekly briefing")
    await app.start_session(client, settings, session_id, user_id)
    await app.send_session_message(client, session_id, "m1", SHARE)
    approval = await eventually(lambda: _pending_approval(client, session_id))
    preferences = {"m2": "Lead with decisions.", "m3": "Keep it to one page."}
    for message_id, text in preferences.items():
        assert (await app.send_session_message(client, session_id, message_id, text)).disposition == "joined"
    # Retrying acceptance must neither add a second source interaction nor
    # require another user turn before these corrections can become memory.
    await app.send_session_message(client, session_id, "m2", preferences["m2"])

    async def remembered():
        _, notes = store.current_memory(user_id)
        return notes if {f"User preference: {t}" for t in preferences.values()} <= {n.text for n in notes} else None

    assert await eventually(remembered)
    await app.decide_approval(client, session_id, approval.approval_id, approval.digest, False)
    await eventually(lambda: _event(client, session_id, "assistant"))
    handle = app.session_handle(client, session_id)
    await handle.signal("close")
    await handle.result()
    ids = [f"session-{session_id}/message-m{i}" for i in range(1, 4)]
    assert {i["interaction_id"]: i["text"] for i in store.interactions(ids)} == {
        ids[0]: SHARE,
        ids[1]: preferences["m2"],
        ids[2]: preferences["m3"],
    }
    assert store.unprocessed_count(user_id) == 0
    await assert_replays(handle)


async def test_memory_records_messages_in_acceptance_order_without_blocking_turns(
    client, settings, store, workers, monkeypatch
):
    user_id, session_id = "ordered-memory", "ordered-memory"
    first_started, resume_first = threading.Event(), threading.Event()
    record_interaction = AppStore.record_interaction
    inserted: list[str] = []
    first_attempt = True
    original = SHARE + ". For future reports, lead with updates."
    correction = "Actually, lead with decisions instead of updates."

    def delay_first_write(self, user_id, text, interaction_id=None):
        nonlocal first_attempt
        if text == original and first_attempt:
            first_attempt = False
            first_started.set()
            assert resume_first.wait(10), "test did not release the first memory write"
            raise InjectedFault("retry the earlier source interaction")
        result = record_interaction(self, user_id, text, interaction_id)
        inserted.append(text)
        return result

    monkeypatch.setattr(AppStore, "record_interaction", delay_first_write)
    # Equal timestamps still use insertion order, even when the IDs sort in reverse.
    monkeypatch.setattr("always_on_agents.store.now_iso", lambda: "2026-01-01T00:00:00.000+00:00")
    monkeypatch.setattr(agent_activities, "CHAT_MEMORY_BATCH_SIZE", 1)
    store.upsert_report("ordered-report", user_id, "Weekly report", "# Weekly report")
    await app.start_session(client, settings, session_id, user_id)
    handle = app.session_handle(client, session_id)
    try:
        assert (await app.send_session_message(client, session_id, "z-original", original)).disposition == "started"
        assert await asyncio.to_thread(first_started.wait, 5)
        approval = await eventually(lambda: _pending_approval(client, session_id))
        assert (await app.send_session_message(client, session_id, "a-correction", correction)).disposition == "joined"
        await app.decide_approval(client, session_id, approval.approval_id, approval.digest, False)
        reply = await eventually(lambda: _event(client, session_id, "assistant"))
        assert correction in reply.text  # The turn progressed while memory was unavailable.
        assert inserted == []
        assert store.unprocessed_count(user_id) == 0
        assert store.current_memory(user_id)[0] == 0
        await handle.signal("close")
    finally:
        resume_first.set()

    await handle.result()  # Closing waits for the first retry and then the correction.
    assert inserted == [original, correction]

    async def both_remembered():
        _, notes = store.current_memory(user_id)
        texts = [n.text for n in notes]
        return texts if texts == [f"User preference: {original}", f"User preference: {correction}"] else None

    assert await eventually(both_remembered)
    assert store.unprocessed_count(user_id) == 0
    await assert_replays(handle)


async def test_message_joining_the_final_model_call_is_not_recorded_twice(client, settings, store):
    user_id, session_id = "late-memory", "late-memory"
    async with running_workers(client, settings, FakeModel(latency_seconds=0.4)):
        await app.start_session(client, settings, session_id, user_id)
        await app.send_session_message(client, session_id, "m1", "hello")
        await eventually(lambda: _event(client, session_id, "turn_started"))
        assert (await app.send_session_message(client, session_id, "m2", "Keep it short.")).disposition == "joined"

        async def two_replies():
            replies = await _events_of(client, session_id, "assistant")
            return replies if len(replies) == 2 else None

        await eventually(two_replies)
        handle = app.session_handle(client, session_id)
        await handle.signal("close")
        await handle.result()
        assert store.unprocessed_count(user_id) == 2
        assert {i["text"] for i in store.interactions([f"session-{session_id}/message-m{i}" for i in (1, 2)])} == {
            "hello",
            "Keep it short.",
        }
        await assert_replays(handle)


async def test_timer_accepted_while_closing_is_not_lost(client, settings, store, workers, monkeypatch):
    started, resume = threading.Event(), threading.Event()
    record_interaction = AppStore.record_interaction

    def slow_record(self, *args):
        started.set()
        assert resume.wait(10), "test did not release the memory write"
        return record_interaction(self, *args)

    monkeypatch.setattr(AppStore, "record_interaction", slow_record)
    await app.start_session(client, settings, "closing-timer", "closing-timer")
    await app.send_session_message(client, "closing-timer", "m1", 'Send me "standup" in 60 seconds')
    handle = app.session_handle(client, "closing-timer")
    try:
        assert await asyncio.to_thread(started.wait, 5)
        await eventually(lambda: _event(client, "closing-timer", "assistant"))
        timer = (await app.session_status(client, "closing-timer")).pending_timers[0]
        await handle.signal("close")
        await eventually(lambda: _event(client, "closing-timer", "session_closed"))
        await handle.signal("timer_fired", WakeUp("session-closing-timer", "closing-timer", timer.timer_id, timer.note))
    finally:
        resume.set()
    await handle.result()
    replies = await _events_of(client, "closing-timer", "assistant")
    assert len(replies) == 2 and replies[-1].text == "standup"
    await assert_replays(handle)


async def _events_of(client, session_id, kind):
    return [e for e in await app.session_events(client, session_id) if e.kind == kind]


@pytest.fixture
async def paused_research(client, settings, request, monkeypatch):
    started, finish = asyncio.Event(), asyncio.Event()
    monkeypatch.setattr(agent_activities, "CHAT_MEMORY_BATCH_SIZE", 10)

    class GatedResearch(FakeModel):
        async def complete(self, request):
            if request.purpose == "research":
                started.set()
                await finish.wait()
            return await super().complete(request)

    sid = request.node.name
    async with running_workers(client, settings, GatedResearch()):
        try:
            await app.start_session(client, settings, sid, sid)
            await app.send_session_message(client, sid, "m1", "Research competitor pricing.")
            await asyncio.wait_for(started.wait(), timeout=10)
            ack = await eventually(lambda: _event(client, sid, "assistant"))
            (job_id,) = (await app.session_status(client, sid)).pending_research
            assert job_id in ack.text
            yield sid, job_id, finish
        finally:
            finish.set()


async def test_research_waits_behind_approval_without_blocking_chat(client, store, paused_research):
    sid, job_id, finish = paused_research
    handle = app.session_handle(client, sid)
    store.upsert_report("r1", sid, "Weekly briefing", "# Weekly briefing")
    await handle.signal("research_ready", "unknown-job")
    await app.send_session_message(client, sid, "m2", "Keep it short.")
    ack = await _event(client, sid, "assistant")
    reply = await eventually(lambda: _event(client, sid, "assistant", ack.seq))
    assert "Keep it short." in reply.text
    assert not store.ops("tool:get_research_result")

    await app.send_session_message(client, sid, "m3", SHARE)
    approval = await eventually(lambda: _pending_approval(client, sid))
    finish.set()
    ready = await eventually(lambda: _event(client, sid, "research_ready"))
    assert ready.data["job_id"] == job_id
    await handle.signal("research_ready", job_id)
    status = await app.session_status(client, sid)
    assert status.pending_approvals == [approval] and status.queued_messages == 1
    assert not status.pending_research
    await app.decide_approval(client, sid, approval.approval_id, approval.digest, False)
    denial = await eventually(lambda: _event(client, sid, "assistant", ready.seq))
    assert "did not share" in denial.text
    answer = await eventually(lambda: _event(client, sid, "assistant", denial.seq))
    assert "Two competitors" in answer.text
    await handle.signal("close")
    await handle.result()
    assert len(await _events_of(client, sid, "research_ready")) == 1
    assert len(store.ops("tool:get_research_result")) == 1
    assert store.unprocessed_count(sid) == 3  # Only the three messages from the user.
    await assert_replays(handle)


async def test_research_can_finish_after_chat_closes(client, paused_research):
    sid, job_id, finish = paused_research
    handle = app.session_handle(client, sid)
    await handle.signal("close")
    assert await asyncio.wait_for(handle.result(), timeout=10) == "closed"
    finish.set()
    job = client.get_workflow_handle(job_id, result_type=ResearchOutcome)
    outcome = await asyncio.wait_for(job.result(), timeout=15)
    assert "Two competitors" in outcome.summary
    await assert_replays(job)


async def test_cancelled_research_releases_its_slot(client, paused_research):
    sid, job_id, finish = paused_research
    job = client.get_workflow_handle(job_id)
    await job.cancel()
    ready = await eventually(lambda: _event(client, sid, "research_ready"))
    finish.set()
    reply = await eventually(lambda: _event(client, sid, "assistant", ready.seq))
    assert reply.text == "Research failed."
    assert not (await app.session_status(client, sid)).pending_research
    handle = app.session_handle(client, sid)
    await handle.signal("close")
    await handle.result()
    await assert_replays(job)
    await assert_replays(handle)


async def test_timer_wakes_the_session_later(client, settings, store, workers):
    await app.start_session(client, settings, "s6", "frank")
    await app.send_session_message(client, "s6", "m1", 'Send me "hello" in 2 seconds')

    timer_set = await eventually(lambda: _event(client, "s6", "timer_set"))
    status = await app.session_status(client, "s6")
    assert [t.timer_id for t in status.pending_timers] == [timer_set.data["timer_id"]]

    # The delayed job is a Standalone Activity submitted through the shared scheduling path.
    job = client.get_activity_handle(f"timer-{timer_set.data['timer_id']}")
    assert (await job.describe()).start_delay.total_seconds() == 2

    async def woke_and_replied():
        replies = [e.text for e in await _events_of(client, "s6", "assistant")]
        return replies if "hello" in replies else None

    replies = await eventually(woke_and_replied, timeout=30)
    assert replies[0].startswith("OK, I'll do that")
    assert await _event(client, "s6", "timer_fired")
    assert (await app.session_status(client, "s6")).pending_timers == []
    activities = agent_activities.AgentActivities(store, FakeModel(), client, settings)
    assert not await activities.cancel_wakeup(timer_set.data["timer_id"])  # Too late to cancel.


async def test_cancel_reminder_survives_restart_and_late_signal(client, settings, store):
    sid = "cancel-reminder"
    async with running_workers(client, settings):
        await app.start_session(client, settings, sid, sid)
        await app.send_session_message(client, sid, "set", 'Send me "check prices" in 60 seconds')
        await eventually(lambda: _event(client, sid, "assistant"))
        (timer,) = (await app.session_status(client, sid)).pending_timers

    async with running_workers(client, settings):
        await app.send_session_message(client, sid, "cancel", "Cancel that reminder.")
        event = await eventually(lambda: _event(client, sid, "timer_cancelled"))
        assert event.data["timer_id"] == timer.timer_id
        job = client.get_activity_handle(f"timer-{timer.timer_id}")
        assert (await job.describe()).status == ActivityExecutionStatus.CANCELED
        activities = agent_activities.AgentActivities(store, FakeModel(), client, settings)
        assert await activities.cancel_wakeup(timer.timer_id)  # A retry can confirm the original cancellation.
        handle = app.session_handle(client, sid)
        await handle.signal("timer_fired", WakeUp(handle.id, sid, timer.timer_id, timer.note))
        await handle.signal("close")
        await handle.result()
        assert not (await app.session_status(client, sid)).pending_timers
        assert not await _event(client, sid, "timer_fired")
        assert store.outbox(sid) == []
        await assert_replays(handle)


async def test_timer_after_the_session_ends_goes_to_the_outbox(client, settings, store, workers):
    await app.start_session(client, settings, "s7", "gina")
    await app.send_session_message(client, "s7", "m1", 'Send me "standup in 5" in 2 seconds')
    await eventually(lambda: _event(client, "s7", "assistant"))
    await app.session_handle(client, "s7").signal("close")

    async def delivered():
        return [m for m in store.outbox("gina") if m["message_id"].startswith("timer:")]

    reminders = await eventually(delivered, timeout=30)
    assert "standup in 5" in reminders[0]["body"]


async def test_chat_can_schedule_a_briefing(client, settings, store, workers):
    await app.start_session(client, settings, "s8", "hana")
    await app.send_session_message(client, "s8", "m1", "Prepare my briefing in 1 second")
    reply = await eventually(lambda: _event(client, "s8", "assistant"))
    briefing_id = reply.text.split()[2]
    assert briefing_id.startswith("briefing-hana-chat-")

    outcome = await client.get_activity_handle(briefing_id).result()
    assert outcome["delivered"] if isinstance(outcome, dict) else outcome.delivered
    assert any(m["message_id"] == f"{briefing_id}:delivery" for m in store.outbox("hana"))


async def test_what_the_user_says_reaches_memory(client, settings, store, workers):
    await app.start_session(client, settings, "s9", "ivan")
    for i, text in enumerate(["Lead with decisions.", "Bold the due dates.", "Keep it to one page."]):
        await app.send_session_message(client, "s9", f"m{i}", text, mode="queue")

    async def published():
        revision, notes = store.current_memory("ivan")
        return notes if revision >= 1 and len(notes) == 3 else None

    notes = await eventually(published, timeout=30)
    assert {n.text for n in notes} == {
        "User preference: Lead with decisions.",
        "User preference: Bold the due dates.",
        "User preference: Keep it to one page.",
    }


async def test_chat_sets_moves_and_cancels_the_weekly_briefing(client, settings, store, workers):
    await app.start_session(client, settings, "s10", "jo")

    async def reply_to(message_id, text):
        seen = await app.session_events(client, "s10", 0)
        after = seen[-1].seq if seen else 0
        await app.send_session_message(client, "s10", message_id, text)
        return (await eventually(lambda: _event(client, "s10", "assistant", after))).text

    reply = await reply_to("m1", "Send me my briefing every Monday at 8am America/New_York")
    assert reply == "Your weekly briefing runs Mondays at 08:00 (America/New_York)."

    # Asking again with a new time moves the same Schedule rather than adding one.
    reply = await reply_to("m2", "Actually, every Friday at 4:30pm")
    assert reply == "Your weekly briefing runs Fridays at 16:30 (UTC)."
    weekly = await scheduling.describe_weekly_briefing(client, "jo")
    assert weekly["schedule_id"] == "weekly-briefing-jo" and weekly["when"] == "Fridays at 16:30"
    assert weekly["next_runs"]

    assert await reply_to("m3", "When is my weekly briefing?") == "Your weekly briefing runs Fridays at 16:30 (UTC)."
    assert await reply_to("m4", "Cancel my weekly briefing") == "Your weekly briefing is cancelled."
    assert await scheduling.describe_weekly_briefing(client, "jo") is None
