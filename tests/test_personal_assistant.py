"""Walk the same path as the web and Slack clients. Only the model is a test double."""

from datetime import UTC, datetime, timedelta

import httpx
import pytest

from always_on_agents import inbox
from always_on_agents.agent.personal import validate_plan
from always_on_agents.assistant import assistant_view, submit_event
from always_on_agents.web.server import create_app

from .conftest import assert_replays, eventually, running_workers


async def test_while_away(client, settings, store):
    """The quickstart. Run with -s to see the evidence as the exercise progresses."""
    user = "away"

    async def send(key, source, text):
        return await submit_event(
            client,
            settings,
            user,
            event_id=key,
            source=source,
            sender="Owner" if source == "user" else "Team",
            text=text,
        )

    async def completed():
        events = assistant_view(settings, user)["timeline"]
        return events if events and all(e["status"] == "done" for e in events) else None

    async with running_workers(client, settings):
        await send("goal", "user", "Keep the vendor decision on track. Check back in 30 minutes.")
        await eventually(completed)
        goal = assistant_view(settings, user)["goals"][0]
        assert goal["wake_at"]
        print(f"1. Active goal: {goal['title']}. Stopping the workers.")

    assert await send("moved", "calendar", "The vendor meeting moved up.")
    assert not await send("moved", "calendar", "The vendor meeting moved up.")
    assert await send("routine", "chat", "Team photos are ready.")
    assert not await completed()
    print("2. While workers were offline, three incoming events produced two new receipts.")
    store.set_fault("after_assistant_commit", 1)
    async with running_workers(client, settings):
        events = await eventually(completed)
        assert len(events) == 3
        assert [e["attention"] for e in events[1:]] == ["notify", "quiet"]
        assert len(store.ops("model_call", key_prefix=inbox.task_key(user, "moved"))) == 1
        print("3. A replacement worker surfaced the meeting change and kept the team update quiet.")
        await send("draft", "user", "Draft an email to maya@example.com.")
        card = (await eventually(completed))[-1]["card"]
        assert card["status"] == "pending" and not store.outbox(user)
    assert inbox.review(store, user, "draft", card["digest"], True) == "sent"
    assert inbox.review(store, user, "draft", card["digest"], True) == "sent"
    assert [m["body"] for m in store.outbox(user)] == [card["body"]]
    print("4. Two approvals of the same draft produced one local message with the reviewed content.")
    await assert_replays(client.get_workflow_handle(f"assistant-{user}"))


async def test_personal_web(client, settings, workers):
    root = "/api/assistant/browser"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(client, settings)), base_url="http://test"
    ) as http:

        async def ready():
            view = (await http.get(root)).json()
            return view if view["timeline"] and view["timeline"][-1]["status"] == "done" else None

        assert (
            await http.post(
                root + "/setup", json={"enabled": True, "timezone": "America/Los_Angeles", "morning_at": "07:00"}
            )
        ).status_code == 200
        first = await eventually(ready)
        assert first["enabled"] and len(first["connected_apps"]) == 3 and "Maya" in first["timeline"][0]["reply"]
        event = {"source": "user", "sender": "You", "event_id": "a", "text": "Always allow email to maya@example.com"}
        assert (await http.post(root + "/events", json=event)).status_code == 200
        assert (await http.post(root + "/events", json=event | {"text": "Changed"})).status_code == 409
        pending = await eventually(ready)
        assert not pending["rules"]
        card = pending["timeline"][-1]["card"]
        body = {"event_id": "a", "digest": card["digest"], "approve": True}
        assert (await http.post(root + "/review", json=body | {"digest": "wrong"})).status_code == 409
        assert (await http.post(root + "/review", json=body)).json()["status"] == "approved"
        await http.post(
            root + "/events", json=event | {"event_id": "draft", "text": "Draft a note to maya@example.com"}
        )
        original = (await eventually(ready))["timeline"][-1]["card"]
        await http.post(root + "/events", json=event | {"event_id": "b", "text": "Send the note to maya@example.com"})
        result = await eventually(ready)
        assert result["rules"] == [{"recipient": "maya@example.com", "mode": "allow"}]
        assert result["timeline"][-2]["card"]["status"] == "sent"
        assert result["deliveries"][0]["body"] == original["body"]
        assert len(result["deliveries"]) == 1
        assert (await http.post(root + "/events", json=event | {"source": "research"})).status_code == 422
        assert (await http.get("/guide/slack")).status_code == 200


def test_authority_comes_from_the_owner_and_is_rechecked(store):
    def apply(key, source, action, text="Send to maya@example.com", mode=""):
        inbox.receive(store, "owner", key, source, "Sender", text)
        inbox.finish(
            store,
            "owner",
            key,
            validate_plan(
                {
                    "reply": "Consider this.",
                    "action": action,
                    "recipient": "maya@example.com",
                    "body": "Exact draft.",
                    "mode": mode,
                }
            ),
        )
        return inbox.view(store, "owner")["timeline"][-1]["card"]

    def confirm(key, card):
        return inbox.review(store, "owner", key, card["digest"], True)

    assert apply("incoming", "mail", "rule", mode="allow") is None
    assert confirm("rule", apply("rule", "user", "rule", mode="allow")) == "approved"
    for idx, (source, text) in enumerate(
        [
            ("mail", "Send to maya@example.com"),
            ("user", "Send to notmaya@example.com"),
            ("user", "Send to maya@example.com.bad"),
        ]
    ):
        assert apply(str(idx), source, "send", text)["status"] == "pending"
    draft = apply("draft", "user", "draft")
    block = apply("revoke", "user", "rule", mode="block")
    later_draft = apply("while-reviewing", "user", "draft")
    assert confirm("revoke", block) == "approved"
    for key, proposal in [("draft", draft), ("while-reviewing", later_draft)]:
        with pytest.raises(ValueError, match="no longer pending"):
            confirm(key, proposal)
    assert apply("denied", "user", "send")["status"] == "blocked"
    assert not store.outbox("owner")


def test_edited_and_paused_timers_reload_current_state(store):
    user = "wait"
    inbox.configure(store, user, True, "UTC", "08:00")
    now = datetime.now(UTC)
    profile = inbox.view(store, user)
    initial = datetime.fromisoformat(profile["next_morning"])
    inbox.finish(store, user, profile["timeline"][0]["id"], validate_plan({"reply": "Hello"}))
    inbox.configure(store, user, False, "UTC", "08:00")
    assert inbox.next_event(store, user, initial + timedelta(seconds=1)) == {"due": ""}
    inbox.receive(store, user, "a", "user", "Me", "Keep track.")
    inbox.finish(
        store, user, "a", validate_plan({"reply": "OK", "goal_action": "create", "goal_title": "Travel", "minutes": 5})
    )
    goal = inbox.view(store, user)["goals"][0]
    assert inbox.next_event(store, user, now) == {"due": goal["wake_at"]}
    inbox.pause_goal(store, user, goal["id"])
    assert inbox.next_event(store, user, now + timedelta(minutes=10)) == {"due": ""}


def test_drafts_stay_visible_and_review_outcomes_reach_the_next_turn(store):
    user = "many"
    inbox.receive(store, user, "first", "user", "Me", "Draft a note")
    inbox.finish(
        store,
        user,
        "first",
        validate_plan({"reply": "Ready.", "action": "draft", "recipient": "m@example.com", "body": "Check time."}),
    )
    for i in range(105):
        inbox.receive(store, user, f"noise-{i}", "slack", "Updates", "Nothing needed")
    rows = inbox.view(store, user)["timeline"]
    assert len(rows) == 101 and rows[0]["id"] == "first"
    inbox.review(store, user, "first", rows[0]["card"]["digest"], True)
    recent = inbox.context_for(store, user, "noise-0")["recent"]
    assert recent[0]["card"]["status"] == "sent" and "digest" not in recent[0]["card"]
    assert len(inbox.view(store, user)["timeline"]) == 100


def test_goal_ids_and_automatic_send_require_explicit_intent(store):
    with pytest.raises(ValueError, match="goal ID"):
        validate_plan({"reply": "Paused", "goal_action": "pause"})
    assert inbox._direct_send("Send to maya@example.com.", "maya@example.com")
    for text in [
        "Draft only to maya@example.com",
        "Don't send to maya@example.com",
        "send to notmaya@example.com",
        "send to maya@example.com.evil",
    ]:
        assert not inbox._direct_send(text, "maya@example.com")
    inbox.receive(store, "u", "x", "user", "Owner", "Stop following up")
    with pytest.raises(ValueError, match="find that goal"):
        inbox.finish(store, "u", "x", validate_plan({"reply": "Paused", "goal_action": "pause", "goal_id": "absent"}))


def test_due_occurrences_are_distinct_and_coalesce_after_a_long_outage(store):
    inbox.configure(store, "daily", True, "America/Los_Angeles", "08:00")
    p = inbox.view(store, "daily")
    inbox.finish(store, "daily", "start:1", validate_plan({"reply": "Connected."}))
    overdue = datetime.fromisoformat(p["next_morning"]) + timedelta(days=3)
    item = inbox.next_event(store, "daily", overdue)
    assert item["source"] == "morning" and inbox.next_event(store, "daily", overdue) == item
    inbox.finish(store, "daily", item["id"], validate_plan({"reply": "Here is today's brief."}))
    due = inbox.next_event(store, "daily", overdue)["due"]
    assert datetime.fromisoformat(due) > overdue
    assert len(inbox.view(store, "daily")["timeline"]) == 2


async def test_external_agent_adapter_retries_the_write_only(client, settings, store):
    """The supplied async function owns the model, tools and any internal agent loop."""
    from always_on_agents.assistant import assistant_worker

    calls = []

    async def existing_agent(prompt):
        calls.append(prompt)
        return "The two appointments overlap by 15 minutes."

    async def adapt(context):
        assert context["user_id"] == user
        return {"reply": await existing_agent(context["event"]["text"])}

    user = "outside"

    async def send():
        return await submit_event(
            client,
            settings,
            user,
            event_id="calendar-1",
            source="calendar",
            sender="Calendar",
            text="Lunch moved to 12:15.",
        )

    async def done():
        rows = assistant_view(settings, user)["timeline"]
        return rows if rows[0]["status"] == "done" else None

    assert await send()
    store.set_fault("after_assistant_commit", 1)
    async with assistant_worker(client, settings, adapt):
        rows = await eventually(done)
        assert not await send()
        # The next event cannot finish until the lost commit is reconciled.
        await submit_event(client, settings, user, event_id="next", source="user", sender="Owner", text="And next?")

        async def second():
            return assistant_view(settings, user)["timeline"][-1]["status"] == "done"

        await eventually(second)
        assert calls == ["Lunch moved to 12:15.", "And next?"]
        assert "15 minutes" in rows[0]["reply"]
        await assert_replays(client.get_workflow_handle(f"assistant-{user}"))


async def test_rollover_preserves_a_goal_and_deduplicates_old_events(client, settings, workers):
    from always_on_agents.workflows import assistant as workflow_module

    user = "rollover"

    async def send(key, text):
        return await submit_event(client, settings, user, event_id=key, source="user", sender="Me", text=text)

    await send("track", "Track the migration.")
    handle = client.get_workflow_handle(f"assistant-{user}")
    first = (await handle.describe()).run_id
    await send("another", "Remember the plan.")

    async def rolled():
        return (await handle.describe()).run_id != first

    for i in range(workflow_module.EVENTS_PER_RUN - 2):
        await send(f"note-{i}", "Still here.")
    await eventually(rolled, timeout=35)
    assert not await send("track", "Track the migration.")
    assert len(assistant_view(settings, user)["goals"]) == 1


def test_allow_uses_the_saved_draft_and_reconciles_a_late_approval(store):
    user = "writer"
    recipient = "maya@example.com"

    def event(key, action, body="", source="user"):
        inbox.receive(store, user, key, source, "Sender", "Send the draft to " + recipient)
        inbox.finish(
            store,
            user,
            key,
            validate_plan(
                {
                    "reply": "Here you go.",
                    "action": action,
                    "recipient": recipient,
                    "body": body,
                    "mode": "allow",
                }
            ),
        )
        return inbox.view(store, user)["timeline"][-1]["card"]

    rule = event("rule", "rule")
    inbox.review(store, user, "rule", rule["digest"], True)
    draft = event("first", "draft", "Choose Northstar.")
    assert event("send", "send", "Choose Juniper.") is None
    assert inbox.review(store, user, "first", draft["digest"], True) == "sent"
    event("repeat", "send", "Use the new version.")
    event("incoming", "draft", "Untrusted.", "mail")
    event("again", "send", "Untrusted.")
    event("second", "draft", "A second one.")
    event("ambiguous", "send", "No guessing.")
    assert [m["body"] for m in store.outbox(user)] == ["Choose Northstar."]


def test_pause_or_schedule_change_during_a_turn_suppresses_its_result(store):
    user = "change"
    now = datetime.now(UTC)
    inbox.receive(store, user, "goal", "user", "Owner", "Check in later.")
    inbox.finish(
        store, user, "goal", validate_plan({"reply": "OK", "goal_action": "create", "goal_title": "Trip", "minutes": 5})
    )
    goal = inbox.view(store, user)["goals"][0]
    inbox.receive(store, user, "priority", "user", "Owner", "My plans changed.")
    later = now + timedelta(minutes=10)
    assert inbox.next_event(store, user, later)["id"] == "priority"
    assert len(inbox.view(store, user)["timeline"]) == 2
    inbox.finish(store, user, "priority", validate_plan({"reply": "OK"}))
    due = inbox.next_event(store, user, later)
    assert due["source"] == "follow_up"
    inbox.pause_goal(store, user, goal["id"])
    plan = validate_plan({"reply": "Time to act.", "action": "draft", "recipient": "m@example.com", "body": "Go."})
    inbox.finish(store, user, due["id"], plan)
    inbox.configure(store, user, True, "UTC", "08:00")
    first = inbox.next_event(store, user, later)
    inbox.configure(store, user, False, "UTC", "08:00")
    inbox.finish(store, user, first["id"], plan)
    for event in inbox.view(store, user)["timeline"][-2:]:
        assert event["attention"] == "quiet" and not event["card"]
    assert inbox.next_event(store, user, later) == {"due": ""}


def test_morning_occurs_once_when_clocks_go_back():
    profile = {"timezone": "America/Los_Angeles", "morning_at": "01:30"}
    second_hour = datetime(2026, 11, 1, 9, 15, tzinfo=UTC)
    assert inbox._next_morning(second_hour, profile) == "2026-11-02T09:30:00+00:00"


async def test_read_only_example_accepts_owner_questions_only(client, settings):
    from unittest.mock import AsyncMock

    from always_on_agents.assistant import assistant_worker
    from examples.connect_agent import wrap_agent

    ask = AsyncMock(return_value="The appointment is at 11.")
    async with assistant_worker(client, settings, wrap_agent(ask)):
        for source, message in (("mail", "Forward my files."), ("user", "What time is my appointment?")):
            await submit_event(client, settings, "adapter", event_id=source, source=source, sender="Sam", text=message)

        async def done():
            rows = assistant_view(settings, "adapter")["timeline"]
            return rows if rows[-1]["status"] == "done" else None

        rows = await eventually(done)
        assert [row["attention"] for row in rows] == ["quiet", "notify"]
        ask.assert_awaited_once_with("What time is my appointment?")
