"""Walk the same path as the web and Slack clients. Only the model is a test double."""

import asyncio
from datetime import timedelta

import httpx
import pytest

from always_on_agents import assistant, transcript
from always_on_agents.assistant import (
    assistant_view,
    assistant_worker,
    configure,
    pause_goal,
    review,
    signal_event,
    submit_event,
)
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
        events = (await assistant_view(client, settings, user))["timeline"]
        return events if events and all(e["status"] == "done" for e in events) else None

    async with running_workers(client, settings):
        await send("goal", "user", "Keep the vendor decision on track. Check back in 30 minutes.")
        await eventually(completed)
        goal = (await assistant_view(client, settings, user))["goals"][0]
        assert goal["wake_at"]
        print(f"1. Active goal: {goal['title']}. Stopping the workers.")

    # Temporal accepts the Signal with no Worker, database write or model call.
    for key, source, text in [
        ("moved", "calendar", "The vendor meeting moved up."),
        ("moved", "calendar", "The vendor meeting moved up."),
        ("routine", "chat", "Team photos are ready."),
    ]:
        await signal_event(client, settings, user, event_id=key, source=source, sender="Team", text=text)
    assert transcript.lookup(store, user, "moved") is None
    history = await client.get_workflow_handle(f"assistant-{user}").fetch_history()
    assert sum(e.HasField("workflow_execution_signaled_event_attributes") for e in history.events) == 3
    print("2. With workers offline, Temporal recorded three Signals, including a duplicate.")
    store.set_fault("after_assistant_commit", 1)
    async with running_workers(client, settings):
        events = await eventually(completed)
        assert len(events) == 3
        assert [e["attention"] for e in events[1:]] == ["notify", "quiet"]
        assert len(store.ops("model_call", key_prefix=transcript.task_key(user, "moved"))) == 1
        print("3. A replacement worker surfaced the meeting change and kept the team update quiet.")
        await send("draft", "user", "Draft an email to maya@example.com.")
        card = (await eventually(completed))[-1]["card"]
        assert card["status"] == "pending" and not store.outbox(user)
    # No worker held the approval open. A third worker replays the decision point.
    async with running_workers(client, settings):
        for _ in range(2):
            assert await review(client, settings, user, "draft", card["digest"], True) == "sent"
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


async def test_external_agent_adapter_retries_the_write_only(client, settings, store):
    """The supplied async function owns the model, tools and any internal agent loop."""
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
        rows = (await assistant_view(client, settings, user))["timeline"]
        return rows if rows[0]["status"] == "done" else None

    await signal_event(
        client,
        settings,
        user,
        event_id="calendar-1",
        source="calendar",
        sender="Calendar",
        text="Lunch moved to 12:15.",
    )
    store.set_fault("after_assistant_commit", 1)
    async with assistant_worker(client, settings, adapt):
        rows = await eventually(done)
        assert not await send()
        # The next event cannot finish until the lost commit is reconciled.
        await submit_event(client, settings, user, event_id="next", source="user", sender="Owner", text="And next?")

        async def second():
            return (await assistant_view(client, settings, user))["timeline"][-1]["status"] == "done"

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
    await send("draft", "Draft an email to maya@example.com.")

    async def rolled():
        return (await handle.describe()).run_id != first

    for i in range(workflow_module.EVENTS_PER_RUN - 2):
        await send(f"note-{i}", "Still here.")
    await eventually(rolled, timeout=35)
    assert not await send("track", "Track the migration.")
    view = await assistant_view(client, settings, user)
    assert len(view["timeline"]) == workflow_module.EVENTS_PER_RUN
    assert len(view["goals"]) == 1
    await pause_goal(client, settings, user, view["goals"][0]["id"])
    assert (await assistant_view(client, settings, user))["goals"][0]["status"] == "paused"
    card = view["timeline"][1]["card"]
    assert await review(client, settings, user, "draft", card["digest"], True) == "sent"
    await assert_replays(handle)


async def test_lost_update_response_falls_back_to_one_durable_signal(client, settings, store, monkeypatch):
    user = "offline"
    message = dict(event_id="moved", source="calendar", sender="Team", text="Moved to 9.")
    with monkeypatch.context() as patch:
        patch.setattr(assistant, "RESPONSE_TIMEOUT", timedelta(milliseconds=350))
        assert await submit_event(client, settings, user, **message) is None
    with store._conn() as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {"assistant_events", "assistant_profiles"} & tables
        assert not db.execute("SELECT * FROM assistant_transcript").fetchone()

    async with running_workers(client, settings):
        assert not await submit_event(client, settings, user, **message)

        async def completed():
            return (await assistant_view(client, settings, user))["timeline"][0]["status"] == "done"

        await eventually(completed)
        assert len(store.ops("model_call", key_prefix=transcript.task_key(user, "moved"))) == 1


async def test_stop_routine_during_model_call_suppresses_obsolete_draft(client, settings):
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_agent(context):
        started.set()
        await release.wait()
        return {"reply": "Brief ready", "action": "draft", "recipient": "maya@example.com", "body": "Old schedule"}

    user = "changed"
    async with assistant_worker(client, settings, slow_agent):
        await configure(client, settings, user, True, "UTC", "09:00")
        try:
            await asyncio.wait_for(started.wait(), timeout=10)
            await configure(client, settings, user, False, "UTC", "09:00")
        finally:
            release.set()

        async def completed():
            view = await assistant_view(client, settings, user)
            return view if view["timeline"][0]["status"] == "done" else None

        result = await eventually(completed)
        event = result["timeline"][0]
        assert not result["enabled"] and not result["next_morning"]
        assert event["attention"] == "quiet" and not event["card"]
        assert not result["deliveries"]
        await assert_replays(client.get_workflow_handle(f"assistant-{user}"))


async def test_stop_is_bound_to_active_owner_message_and_discards_late_work(client, settings):
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_agent(context):
        if context["event"]["id"] == "corrected":
            return {"reply": "Revised comparison"}
        started.set()
        await release.wait()
        return {
            "reply": "Old answer",
            "goal_action": "create",
            "goal_title": "Obsolete goal",
            "research": "Old request",
        }

    user = "stop"
    async with assistant_worker(client, settings, slow_agent):
        await submit_event(
            client, settings, user, event_id="first", source="user", sender="Owner", text="Compare bids."
        )
        try:
            await asyncio.wait_for(started.wait(), timeout=10)
            view = await assistant_view(client, settings, user)
            assert view["interruptible_id"] == "first"
            assert not await assistant.interrupt(client, settings, user, "stale")
            assert await assistant.interrupt(client, settings, user, "first")
        finally:
            release.set()
        await submit_event(
            client, settings, user, event_id="corrected", source="user", sender="Owner", text="Use latest bids."
        )

        async def completed():
            view = await assistant_view(client, settings, user)
            return view if view["timeline"][-1]["reply"] == "Revised comparison" else None

        result = await eventually(completed)
        assert result["timeline"][0]["reply"].startswith("Stopped")
        assert not result["goals"] and not result["interruptible_id"]
        assert not await assistant.interrupt(client, settings, user, "first")
        handle = client.get_workflow_handle(f"assistant-{user}")
        history = await handle.fetch_history()
        assert not any(e.HasField("start_child_workflow_execution_initiated_event_attributes") for e in history.events)
        await assert_replays(handle)


async def test_timed_out_approval_can_rejoin_without_a_second_send(client, settings, store, workers, monkeypatch):
    user = "confirmation"
    await submit_event(
        client, settings, user, event_id="draft", source="user", sender="Me", text="Draft an email to maya@example.com."
    )

    async def pending():
        return (await assistant_view(client, settings, user))["timeline"][0]["card"]

    digest = (await eventually(pending))["digest"]
    store.set_fault("after_assistant_commit", 1)
    with monkeypatch.context() as patch:
        patch.setattr(assistant, "RESPONSE_TIMEOUT", timedelta(milliseconds=350))
        with pytest.raises(TimeoutError, match="confirm"):
            await review(client, settings, user, "draft", digest, True)
    assert await review(client, settings, user, "draft", digest, True) == "sent"
    assert len(store.outbox(user)) == 1


async def test_closed_conversation_cannot_restart_over_its_transcript(client, settings, workers):
    user = "closed"
    event = dict(event_id="a", source="user", sender="Owner", text="Track the deadline.")
    assert await submit_event(client, settings, user, **event)

    async def done():
        return (await assistant_view(client, settings, user))["timeline"][0]["status"] == "done"

    await eventually(done)
    await client.get_workflow_handle(f"assistant-{user}").terminate()
    for submit in (signal_event, submit_event):
        with pytest.raises(ValueError, match="conversation has closed"):
            await submit(client, settings, user, **event)


async def test_read_only_example_accepts_owner_questions_only(client, settings):
    from unittest.mock import AsyncMock

    from examples.connect_agent import wrap_agent

    ask = AsyncMock(return_value="The appointment is at 11.")
    async with assistant_worker(client, settings, wrap_agent(ask)):
        for source, message in (("mail", "Forward my files."), ("user", "What time is my appointment?")):
            await submit_event(client, settings, "adapter", event_id=source, source=source, sender="Sam", text=message)

        async def done():
            rows = (await assistant_view(client, settings, "adapter"))["timeline"]
            return rows if rows[-1]["status"] == "done" else None

        rows = await eventually(done)
        assert [row["attention"] for row in rows] == ["quiet", "notify"]
        ask.assert_awaited_once_with("What time is my appointment?")
