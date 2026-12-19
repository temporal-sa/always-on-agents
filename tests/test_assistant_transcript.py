"""The transcript can display an approval but cannot grant one."""

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from always_on_agents import transcript
from always_on_agents.agent.assistant_state import AssistantState
from always_on_agents.agent.personal import validate_plan

from .conftest import completed_turn


def draft(state, now):
    event = completed_turn(1)
    plan = validate_plan({"reply": "Ready.", "action": "draft", "recipient": "m@example.com", "body": "Check time."})
    state.finish(event, plan, now)
    return event


def test_only_finished_turns_enter_the_archive(store):
    user = "alice"
    with store._conn() as db:
        tables = {r["name"] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert not {"assistant_profiles", "assistant_events"} & tables
    with pytest.raises(sqlite3.IntegrityError):
        transcript.record(store, user, completed_turn(1, status="queued"), {})
    assert transcript.last_seq(store, user) == 0

    event = completed_turn(1)
    transcript.record(store, user, event, {})
    transcript.record(store, "bob", completed_turn(1, text="Private."), {})
    with pytest.raises(ValueError, match="different content"):
        transcript.record(store, user, completed_turn(1, text="Conflicting."), {})

    # The Workflow can still report a turn in flight just after the Activity committed it.
    queued = [completed_turn(1, status="queued"), completed_turn(2)]
    profile = AssistantState(user).profile
    view = transcript.view(store, user, profile, queued)
    assert view["timeline"] == [event, dict(queued[1], status="queued", reply="", attention="quiet")]
    assert transcript.events_after(store, user, 0) == [event]
    assert transcript.last_seq(store, user) == 1
    assert transcript.context_for(store, user, event, profile, skip_recorded=True) is None
    context = transcript.context_for(store, user, queued[1], profile, skip_recorded=True)
    assert [message["text"] for message in context["recent"]] == [event["text"]]


def test_drafts_stay_visible_and_review_outcomes_reach_the_next_turn(store):
    user = "alice"
    state = AssistantState(user)
    now = datetime.now(UTC)
    event = draft(state, now)
    transcript.record(store, user, event, {})
    for seq in range(2, 107):
        transcript.record(store, user, completed_turn(seq, source="chat", attention="quiet"), {})
    rows = transcript.view(store, user, state.profile, [], pending_ids=list(state.pending))["timeline"]
    assert len(rows) == 101 and rows[0] == event
    assert len(transcript.events_after(store, user, 0)) == 100
    assert len(transcript.events_after(store, user, 100)) == 6

    changes = state.review("1", event["card"]["digest"], True, now)
    transcript.record(store, user, None, changes)
    transcript.record(store, user, None, changes)  # lost acknowledgement
    transcript.record(store, user, event, {})  # stale attempt cannot reopen the draft
    assert [m["body"] for m in store.outbox(user)] == ["Check time."]
    assert transcript.lookup(store, user, "1")["card"]["status"] == "sent"
    recent = transcript.context_for(store, user, completed_turn(2), state.profile)["recent"]
    assert len(recent) == 1 and recent[0]["card"]["status"] == "sent"
    assert "digest" not in recent[0]["card"]
    assert "digest" not in transcript.context_for(store, user, event, state.profile)["event"]["card"]
    assert len(transcript.context_for(store, user, completed_turn(109), state.profile)["recent"]) == 14
    repeated = [dict(event, seq=107)]
    rows = transcript.view(store, user, state.profile, repeated, pending_ids=list(state.pending))["timeline"]
    assert [row["seq"] for row in rows] == list(range(7, 107))


def test_conflicting_card_rolls_back_turn_and_delivery(store):
    state = AssistantState("alice")
    now = datetime.now(UTC)
    event = draft(state, now)
    transcript.record(store, state.user, event, {})
    changes = state.review("1", event["card"]["digest"], True, now)
    changes["1"]["body"] = "A different draft"
    with pytest.raises(ValueError, match="conflicts"):
        transcript.record(store, state.user, completed_turn(2), changes)
    assert not store.outbox(state.user)
    assert transcript.lookup(store, state.user, "2") is None
    assert transcript.lookup(store, state.user, "1") == event


def test_expiry_is_display_only(store):
    state = AssistantState("alice")
    event = draft(state, datetime.now(UTC) - timedelta(days=2))
    transcript.record(store, state.user, event, {})
    view = transcript.view(store, state.user, state.profile, [])
    assert view["timeline"][0]["card"]["status"] == "expired"
    assert transcript.lookup(store, state.user, "1")["card"]["status"] == "pending"
    assert not store.outbox(state.user)
