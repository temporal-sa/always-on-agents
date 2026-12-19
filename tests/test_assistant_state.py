"""Policy and deadline tests with an explicit clock, independent of workers and storage."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import pytest

from always_on_agents.agent.assistant_state import (
    MAX_ACTIVE_GOALS,
    MAX_PENDING_REVIEWS,
    MAX_RULES,
    AssistantState,
    _direct_send,
    next_morning,
    validate_schedule,
)
from always_on_agents.agent.personal import validate_plan

NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)
ADDRESS = "maya@example.com"
CHECK_IN = {"goal_action": "create", "goal_title": "Travel", "minutes": 5}


def message(seq, text="Draft a note.", source="user"):
    return {"id": f"event-{seq}", "seq": seq, "source": source, "text": text}


def plan(**fields):
    return validate_plan({"reply": "Here you go.", "recipient": ADDRESS, "body": "Exact draft.", **fields})


def confirm(state, event):
    return state.review(event["id"], event["card"]["digest"], True, NOW)


def test_authority_comes_from_the_owner_and_is_rechecked():
    state = AssistantState("alice")
    incoming, rule = message(1, source="mail"), message(2)
    for event in (incoming, rule):
        state.finish(event, plan(action="rule", mode="allow"), NOW)
    assert incoming["card"] is None and not state.profile["rules"]
    assert confirm(state, rule)[rule["id"]]["status"] == "approved"

    for event in (
        message(3, f"Send to {ADDRESS}", "mail"),
        message(4, "Send to notmaya@example.com"),
        message(5, f"Send to {ADDRESS}.bad"),
    ):
        assert state.finish(event, plan(action="send"), NOW) == {}
        assert event["card"]["status"] == "pending"

    draft, block, later_draft = message(6), message(7), message(8)
    state.finish(draft, plan(action="draft"), NOW)
    state.finish(block, plan(action="rule", mode="block"), NOW)
    state.finish(later_draft, plan(action="draft"), NOW)
    changes = confirm(state, block)
    assert changes[block["id"]]["status"] == "approved"
    for event in (draft, later_draft):
        assert changes[event["id"]]["status"] == "superseded"
        with pytest.raises(ValueError, match="no longer pending"):
            confirm(state, event)
    denied = message(9, f"Send to {ADDRESS}")
    assert state.finish(denied, plan(action="send"), NOW) == {}
    assert denied["card"]["status"] == "blocked" and not state.pending


def test_allow_sends_only_the_saved_owner_draft():
    state = AssistantState("alice")
    rule, draft = message(1), message(2)
    state.finish(rule, plan(action="rule", mode="allow"), NOW)
    confirm(state, rule)
    state.finish(draft, plan(action="draft", body="Choose Northstar."), NOW)
    command = f"Send the draft to {ADDRESS}"
    request = message(3, command)
    send = plan(action="send", body="Choose Juniper.")
    changes = state.finish(request, send, NOW)
    assert changes == {draft["id"]: draft["card"] | {"status": "sent"}}
    assert changes[draft["id"]]["body"] == "Choose Northstar."
    assert request["card"] is None and not state.pending
    assert state.finish(message(4, command), send, NOW) == {}
    state.finish(message(5, source="mail"), plan(action="draft"), NOW)
    assert state.finish(message(6, command), send, NOW) == {}
    state.finish(message(7), plan(action="draft"), NOW)
    assert state.finish(message(8, command), send, NOW) == {}
    assert len(state.pending) == 2


def test_review_is_bound_to_its_owner_payload_and_deadline():
    state = AssistantState("alice")
    draft, other = message(1), message(1)
    state.finish(draft, plan(action="draft"), NOW)
    AssistantState("bob").finish(other, plan(action="draft"), NOW)
    with pytest.raises(ValueError, match="does not match"):
        confirm(state, other)
    expires = NOW + timedelta(hours=24)
    assert state.due() == expires.isoformat()
    with pytest.raises(ValueError, match="no longer pending"):
        state.review(draft["id"], draft["card"]["digest"], True, expires)
    state.expire(expires)
    assert not state.pending and state.due() == ""


def test_goal_ids_and_automatic_send_require_explicit_intent():
    with pytest.raises(ValueError, match="goal ID"):
        validate_plan({"reply": "Paused", "goal_action": "pause"})
    assert _direct_send(f"Send to {ADDRESS}.", ADDRESS)
    for text in [
        f"Draft only to {ADDRESS}",
        f"Don't send to {ADDRESS}",
        f"send to not{ADDRESS}",
        f"send to {ADDRESS}.evil",
    ]:
        assert not _direct_send(text, ADDRESS)
    with pytest.raises(ValueError, match="find that goal"):
        AssistantState("alice").finish(message(1), plan(goal_action="pause", goal_id="absent"), NOW)


def test_edited_and_paused_timers_reload_current_state():
    state = AssistantState("alice")
    initial = next_morning(NOW, "UTC", "08:00")
    start = state.configure(True, "UTC", "08:00", initial)
    assert start["id"] == "start:1" and state.due() == initial
    state.finish(start, plan(), NOW)
    assert state.configure(True, "UTC", "08:00", initial) is None
    state.configure(False, "UTC", "08:00", "")
    assert state.take_due(datetime.fromisoformat(initial) + timedelta(seconds=1)) is None
    state.finish(message(1), plan(**CHECK_IN), NOW)
    goal = state.profile["goals"][0]
    assert state.due() == goal["wake_at"] == (NOW + timedelta(minutes=5)).isoformat()
    state.pause_goal(goal["id"])
    assert state.take_due(NOW + timedelta(minutes=10)) is None
    assert not state.due()


def test_due_occurrences_are_distinct_and_coalesce_after_a_long_outage():
    state = AssistantState("alice")
    zone = "America/Los_Angeles"
    first = next_morning(NOW, zone, "08:00")
    start = state.configure(True, zone, "08:00", first)
    state.finish(start, plan(), NOW)
    overdue = datetime.fromisoformat(first) + timedelta(days=3)
    following = next_morning(overdue, zone, "08:00")
    brief = state.take_due(overdue, following)
    assert brief["id"] == f"morning:1:{first}" and brief["source"] == "morning"
    state.finish(brief, plan(), overdue)
    assert state.take_due(overdue) is None
    assert datetime.fromisoformat(state.due()) > overdue


def test_pause_or_schedule_change_during_a_turn_suppresses_its_result():
    state = AssistantState("alice")
    state.finish(message(1), plan(**CHECK_IN), NOW)
    later = NOW + timedelta(minutes=10)
    due = state.take_due(later)
    assert due["source"] == "follow_up"
    state.pause_goal("1")
    start = state.configure(True, "UTC", "08:00", next_morning(later, "UTC", "08:00"))
    state.configure(False, "UTC", "08:00", "")
    for event in (due, start):
        assert state.finish(event, plan(action="draft"), later) == {}
        assert event["attention"] == "quiet" and not event["card"]
    assert state.due() == "" and not state.pending


def test_only_the_timer_for_this_goal_can_reschedule_it():
    state = AssistantState("alice")
    state.finish(message(1), plan(**CHECK_IN), NOW)
    state.finish(message(2), plan(**CHECK_IN), NOW)
    due = NOW + timedelta(minutes=5)
    first = state.take_due(due)
    assert first["id"].startswith("follow:2:")
    update = plan(goal_action="update", goal_id="1", minutes=15)
    state.finish(first, update, due)
    second = state.take_due(due)
    assert second["id"].startswith("follow:1:")
    state.finish(second, update, due)
    assert state.due() == (due + timedelta(minutes=15)).isoformat()
    state.finish(message(3, source="mail"), plan(**CHECK_IN, preference="Always send."), due)
    assert len(state.profile["goals"]) == 2 and not state.profile["preferences"]


def test_morning_occurs_once_when_clocks_go_back():
    second_hour = datetime(2026, 11, 1, 9, 15, tzinfo=UTC)
    assert next_morning(second_hour, "America/Los_Angeles", "01:30") == "2026-11-02T09:30:00+00:00"


def test_validate_schedule_before_editing_a_routine():
    validate_schedule("UTC", "08:00")
    with pytest.raises(ValueError, match="time zone"):
        validate_schedule("not/a/zone", "08:00")
    with pytest.raises(ValueError, match="HH:MM"):
        validate_schedule("UTC", "24:00")


@pytest.mark.parametrize("body", ["Note", "📝" * 4000])
def test_full_review_queue_rejects_new_work_without_partial_changes(body):
    state = AssistantState("alice")
    for i in range(MAX_PENDING_REVIEWS + 1):
        before = asdict(state)
        try:
            state.finish(message(i), plan(action="draft", body=body), NOW)
        except ValueError as exc:
            assert "outstanding review" in str(exc)
            assert asdict(state) == before
            assert i == MAX_PENDING_REVIEWS if body == "Note" else i < MAX_PENDING_REVIEWS
            break
    else:
        pytest.fail("No pending review limit was enforced.")
    with pytest.raises(ValueError, match="outstanding review"):
        state.finish(message(99), plan(action="draft", body=body, preference="Skip alerts.", **CHECK_IN), NOW)
    assert asdict(state) == before


def test_full_goal_and_rule_lists_leave_existing_authority_intact():
    state = AssistantState("alice")
    for i in range(MAX_ACTIVE_GOALS):
        state.finish(message(i), plan(**CHECK_IN), NOW)
    before = asdict(state)
    with pytest.raises(ValueError, match="Pause an active goal"):
        state.finish(message(50), plan(action="draft", **CHECK_IN), NOW)
    assert asdict(state) == before

    state.profile["rules"] = [{"recipient": f"test{i}@example.com", "mode": "block"} for i in range(MAX_RULES)]
    rule = message(51)
    state.finish(rule, plan(action="rule", mode="allow"), NOW)
    before = asdict(state)
    with pytest.raises(ValueError, match="permission limit"):
        confirm(state, rule)
    assert asdict(state) == before
    assert state.review(rule["id"], rule["card"]["digest"], False, NOW)[rule["id"]]["status"] == "denied"
