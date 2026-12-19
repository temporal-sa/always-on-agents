"""Run the research helper on a real Worker with the sample's model and workspace provider."""

import asyncio
import hashlib
import json

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError

from always_on_agents import assistant, transcript
from always_on_agents.workflows.assistant_research import AssistantResearchWorkflow
from always_on_agents.workflows.workspace import WorkspacePoolWorkflow

from .conftest import assert_replays, completed_turn, eventually, running_workers
from .fake_model import FakeModel, _text


@pytest.fixture
def research_task(settings, store):
    task_id = hashlib.sha256(settings.pool_workflow_id.encode()).hexdigest()
    request = {
        "user_id": "alice",
        "task_id": task_id,
        "question": "Which vendor covers Saturday?",
        "parent_id": "assistant-alice",
        "event_id": "ask",
        "enabled": True,
        "pool_workflow_id": settings.pool_workflow_id,
    }

    def completed(user, seq, key, source, sender, text):
        event = completed_turn(seq, id=key, source=source, sender=sender, text=text)
        transcript.record(store, user, event, {})

    completed("alice", 1, "quote", "mail", "Maya", "Juniper now includes Saturdays.")
    completed("alice", 2, "ask", "user", "Alice", request["question"])
    completed("alice", 3, "later", "mail", "Maya", "This arrived after the question.")
    completed("bob", 1, "ask", "user", "Bob", "A different user's information.")
    return request


def test_research_history_is_visible_while_the_reply_waits(store):
    task_id = transcript.task_key("alice", "request")
    key = f"research:{task_id}"
    queued = [{"seq": 1, "id": key, "source": "research", "sender": "Research", "text": "A completed comparison"}]
    event = transcript.view(store, "alice", {"enabled": True}, queued)["timeline"][0]
    assert event["status"] == "queued"
    assert event["research_workflow_id"] == f"assistant-research-{task_id}"


async def test_research_freezes_evidence_and_retries_only_the_failed_step(
    client, settings, store, monkeypatch, research_task
):
    task_id = research_task["task_id"]
    workspace = f"research-{task_id[:32]}"
    events = {}
    attempts = []

    async def deliver(client, settings, user_id, **event):
        assert user_id == "alice"
        attempts.append(event)
        events.setdefault(event["event_id"], event)
        if len(attempts) == 1:
            raise ConnectionError("Signal accepted, acknowledgement lost")

    monkeypatch.setattr(assistant, "signal_event", deliver)
    store.set_fault("snapshot_workspace", 1)

    class Reviewer(FakeModel):
        async def complete(self, request):
            context = json.loads(request.messages[0]["content"])
            ids = {source["id"] for source in context["sources"]}
            assert {"doc-vendor", "ask"} <= ids
            assert "Juniper now includes Saturdays." in request.messages[0]["content"]
            assert "Northstar" in request.messages[0]["content"]
            assert "arrived after" not in request.messages[0]["content"]
            assert "different user" not in request.messages[0]["content"]
            if "draft" not in context:
                return _text("Draft recommendation")
            assert context["draft"] == "Draft recommendation"
            return _text("Maya confirmed that Juniper covers Saturday.")

    async with running_workers(client, settings, Reviewer()):
        job = await client.start_workflow(
            AssistantResearchWorkflow.run, research_task, id=f"helper-{task_id}", task_queue=settings.background_queue
        )
        answer = await asyncio.wait_for(job.result(), 30)
        assert answer == "Maya confirmed that Juniper covers Saturday."
        assert [row["key"] for row in store.ops("model_call")] == [
            f"research-{task_id}/draft",
            f"research-{task_id}/verify",
        ]
        assert [row["attempt"] for row in store.ops("workspace:snapshot")] == [2]
        folder = store.snapshot_dir(workspace, store.latest_snapshot(workspace))
        assert (folder / "answer.md").read_text() == answer
        sources = json.loads((folder / "sources.json").read_text())["sources"]
        assert any(source["title"] == "Maya" and "Saturdays" in source["snippet"] for source in sources)
        assert list(events) == [f"research:{task_id}"]
        assert len(attempts) == 2 and attempts[0] == attempts[1]
        assert attempts[0]["source"] == "research" and answer in attempts[0]["text"]

        async def released():
            pool = client.get_workflow_handle(settings.pool_workflow_id)
            status = await pool.query(WorkspacePoolWorkflow.status)
            return not status.claimed and store.ops("vm:recycle")

        await eventually(released)
        await assert_replays(job)


async def test_terminal_failure_returns_a_notice_without_leaking_errors(
    client, settings, store, monkeypatch, research_task
):
    class Unavailable(FakeModel):
        async def complete(self, request):
            raise ApplicationError("private provider detail", non_retryable=True)

    events = []

    async def deliver(client, settings, user_id, **event):
        events.append(event)

    monkeypatch.setattr(assistant, "signal_event", deliver)
    async with running_workers(client, settings, Unavailable()):
        job = await client.start_workflow(
            AssistantResearchWorkflow.run,
            research_task,
            id=f"helper-{research_task['task_id']}",
            task_queue=settings.background_queue,
        )
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(job.result(), 10)
        assert len(events) == 1 and events[0]["event_id"] == f"research:{research_task['task_id']}"
        assert "try again" in events[0]["text"] and "private provider detail" not in events[0]["text"]
        assert not store.ops("vm:provision")
        await assert_replays(job)


async def test_assistant_handles_another_request_while_the_helper_is_busy(client, settings, store):
    drafting, resume = asyncio.Event(), asyncio.Event()

    class SlowResearch(FakeModel):
        async def complete(self, request):
            if request.purpose == "research" and request.log_key.endswith("/draft"):
                drafting.set()
                await resume.wait()
            return await super().complete(request)

    user = "helper-handoff"
    task_id = transcript.task_key(user, "question")
    result_id = f"research:{task_id}"

    async def send(key, message):
        await assistant.submit_event(client, settings, user, event_id=key, source="user", sender="Owner", text=message)

    async def completed(key):
        view = await assistant.assistant_view(client, settings, user)
        return next((row for row in view["timeline"] if row["id"] == key and row["status"] == "done"), None)

    async with running_workers(client, settings, SlowResearch()):
        await assistant.configure(client, settings, user, True, "UTC", "08:00")
        await send("question", "Research the vendor decision in the background.")
        try:
            await asyncio.wait_for(drafting.wait(), 15)
            await send("next", "Please keep replies short.")
            assert (await eventually(lambda: completed("next")))["reply"]
            assert not await completed(result_id)
            assert not store.ops("vm:provision")
        finally:
            resume.set()
        reply = await eventually(lambda: completed(result_id))
        assert reply["sender"] == "Research" and "Northstar" in reply["reply"]
        assert len(store.ops("model_call", key_prefix=f"research-{task_id}")) == 2
        assert store.latest_snapshot(f"research-{task_id[:32]}")
        helper = client.get_workflow_handle(f"assistant-research-{task_id}")
        await asyncio.wait_for(helper.result(), 10)
        await assert_replays(helper)
        await assert_replays(client.get_workflow_handle(f"assistant-{user}"))
