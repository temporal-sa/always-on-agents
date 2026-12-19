"""An old, idle Workflow resumes with its original receipts and permissions."""

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest
from temporalio import activity, workflow
from temporalio.worker import Worker

from always_on_agents import transcript
from always_on_agents.assistant import assistant_view, review
from always_on_agents.assistant_upgrade import import_assistant
from always_on_agents.slack_bot import Account, SlackBridge

from .conftest import assert_replays, completed_turn, eventually, running_workers


def seed_previous_version(store, user):
    now = datetime.now(UTC)
    draft = {
        "status": "pending",
        "kind": "send",
        "recipient": "maya@example.com",
        "body": "The original draft.",
        "mode": "",
        "digest": "original-digest",
        "expires_at": (now + timedelta(hours=1)).isoformat(),
    }
    expired = draft | {"expires_at": (now - timedelta(hours=1)).isoformat()}
    with store._conn() as db:
        db.executescript("""
            CREATE TABLE assistant_profiles (owner TEXT PRIMARY KEY, data TEXT);
            CREATE TABLE assistant_events (
                seq INTEGER PRIMARY KEY, owner TEXT, id TEXT, source TEXT, sender TEXT, text TEXT,
                created_at TEXT, status TEXT, reply TEXT, attention TEXT, card TEXT
            );
        """)
        db.execute(
            "INSERT INTO assistant_profiles VALUES (?, ?)", (user, json.dumps({"preferences": ["Short briefs"]}))
        )
        db.executemany(
            """INSERT INTO assistant_events VALUES (
                :seq, :owner, :id, :source, :sender, :text, :created_at, :status, :reply, :attention, :card
            )""",
            [
                completed_turn(1, owner=user, status="failed"),
                completed_turn(2, owner=user, card=json.dumps(expired)),
                completed_turn(3, owner=user, card=json.dumps(draft)),
                completed_turn(4, owner="other"),
                completed_turn(5, owner=user, status="queued"),
            ],
        )


def test_import_requires_the_previous_store(store):
    with pytest.raises(ValueError, match="AGENT_DATA_DIR"):
        import_assistant(store, "alice")


def test_linking_slack_before_upgrade_keeps_old_replies_private(settings, store):
    seed_previous_version(store, "alice")
    bridge = SlackBridge(settings, "alice", Account("T1", "U1", frozenset()), "D1")
    bridge.initialize(store)
    import_assistant(store, "alice")
    web = Mock()
    bridge.catch_up(web, store)
    web.chat_postMessage.assert_not_called()

    # The last legacy event was still queued at opt-in. Its eventual reply belongs in Slack.
    transcript.record(store, "alice", completed_turn(5, reply="A new reply."), {})
    bridge.catch_up(web, store)
    assert web.chat_postMessage.call_args.kwargs["text"] == "A new reply."


def test_import_retry_preserves_open_reviews_and_original_receipts(store):
    seed_previous_version(store, "alice")
    snapshot = import_assistant(store, "alice")
    assert snapshot == import_assistant(store, "alice")
    assert snapshot["profile"]["preferences"] == ["Short briefs"]
    assert snapshot["sequence"] == 5
    assert [event["id"] for event in snapshot["queued"]] == ["5"]
    assert list(snapshot["pending"]) == ["3"]
    assert snapshot["pending"]["3"]["card"]["digest"] == "original-digest"
    archived = transcript.events_after(store, "alice", 0)
    assert [event["seq"] for event in archived] == [1, 2, 3]
    assert archived[0]["status"] == "failed"
    assert archived[1]["card"]["status"] == "expired"
    assert not transcript.events_after(store, "other", 0)
    assert not store.outbox("alice")
    with store._conn() as db:
        assert db.execute("SELECT COUNT(*) FROM assistant_events").fetchone()[0] == 5


@workflow.defn(name="AssistantWorkflow", sandboxed=False)
class PreviousAssistant:
    """Record just the final read and wait from the three-argument version."""

    @workflow.run
    async def run(self, user: str, background: str, pool_id: str):
        self.waiting = False
        item = await workflow.execute_activity(
            "next_assistant_event", args=[user, workflow.now()], start_to_close_timeout=timedelta(seconds=15)
        )
        delay = datetime.fromisoformat(item["due"]) - workflow.now() if item["due"] else None
        self.waiting = True
        await workflow.wait_condition(lambda: False, timeout=delay)

    @workflow.query
    def idle(self) -> bool:
        return self.waiting


@pytest.mark.parametrize("user", ["with-timer", "without-timer"])
async def test_live_upgrade_from_an_idle_run(client, settings, store, user):
    seed_previous_version(store, user)

    @activity.defn(name="next_assistant_event")
    async def read(owner: str, now: datetime) -> dict:
        return {"due": (now + timedelta(hours=1)).isoformat() if owner == "with-timer" else ""}

    async with Worker(client, task_queue=settings.interactive_queue, workflows=[PreviousAssistant], activities=[read]):
        handle = await client.start_workflow(
            PreviousAssistant.run,
            args=[user, settings.background_queue, settings.pool_workflow_id],
            id=f"assistant-{user}",
            task_queue=settings.interactive_queue,
        )
        await eventually(lambda: handle.query(PreviousAssistant.idle))

    async with running_workers(client, settings):
        await handle.signal("wake")

        async def completed():
            view = await assistant_view(client, settings, user)
            return view if view["timeline"][-1]["status"] == "done" else None

        view = await eventually(completed)
        assert view["preferences"] == ["Short briefs"]
        assert [event["seq"] for event in view["timeline"]] == [1, 2, 3, 5]
        assert await review(client, settings, user, "3", "original-digest", True) == "sent"
        assert [message["body"] for message in store.outbox(user)] == ["The original draft."]
        await assert_replays(handle)
