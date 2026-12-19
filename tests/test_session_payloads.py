"""Session payload limits bound replay state while keeping accepted work intact."""

from __future__ import annotations

import asyncio
import copy
import json
import shutil
import threading

import pytest
from temporalio.client import WorkflowUpdateFailedError
from temporalio.testing import WorkflowEnvironment

from always_on_agents import app
from always_on_agents.agent.messages import (
    ACTIVITY_RESULT_BYTES,
    APPROVAL_REPORT_BYTES,
    MODEL_REQUEST_BYTES,
    RECENT_CONTEXT_BYTES,
    serialized_size,
)
from always_on_agents.agent.tools import ToolExecutor
from always_on_agents.domain import ModelResponse, ToolResult
from always_on_agents.store import AppStore
from always_on_agents.workflows.session import EVENT_BYTES, SESSION_STATE_BYTES

from .conftest import assert_replays, eventually, running_workers
from .fake_model import FakeModel, _text, _tool_calls


async def _idle(client, session):
    return not (await app.session_status(client, session)).turn_running


def _assert_tool_pairs(messages):
    pending = set()
    for message in messages:
        for block in message["content"] if isinstance(message["content"], list) else []:
            if block.get("type") == "tool_use":
                pending.add(block["id"])
            elif block.get("type") == "tool_result":
                assert block["tool_use_id"] in pending
                pending.remove(block["tool_use_id"])
    assert not pending


async def test_recent_context_and_real_continuation_stay_bounded(settings, store):
    requests = []
    finish_research = asyncio.Event()

    class ChattyModel(FakeModel):
        async def complete(self, request):
            if request.purpose == "memory":
                return _text('{"notes": []}')
            if request.purpose == "research":
                await asyncio.wait_for(finish_research.wait(), timeout=30)
            if request.purpose != "session":
                return await super().complete(request)
            requests.append(copy.deepcopy(request))
            last = request.messages[-1]["content"]
            if isinstance(last, str):
                if last.startswith("Turn "):
                    return _tool_calls(request.messages, [("get_weekly_briefing", {})])
            elif any(b.get("name") == "get_weekly_briefing" for b in request.messages[-2]["content"]):
                return _text("A detailed reply. " + "r" * 20000)
            return await super().complete(request)

    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=shutil.which("temporal"),
        dev_server_extra_args=["--dynamic-config-value", "limit.historyCount.suggestContinueAsNew=90"],
    ) as env:
        client = env.client
        async with running_workers(client, settings, ChattyModel()):
            await app.start_session(client, settings, "bounded-history", "bounded-history")
            handle = app.session_handle(client, "bounded-history")
            runs = {(await handle.describe()).run_id}
            await app.send_session_message(client, "bounded-history", "timer", 'Send me "later" in 120 seconds')
            await eventually(lambda: _idle(client, "bounded-history"))
            await app.send_session_message(client, "bounded-history", "job", "Research competitor pricing.")
            await eventually(lambda: _idle(client, "bounded-history"))
            (job_id,) = (await app.session_status(client, "bounded-history")).pending_research
            for index in range(12):
                await app.send_session_message(
                    client, "bounded-history", f"message-{index}", f"Turn {index}: " + "u" * 4000
                )
                await eventually(lambda: _idle(client, "bounded-history"))
                runs.add((await handle.describe()).run_id)
            status = await app.session_status(client, "bounded-history")
            assert len(status.pending_timers) == 1
            assert status.pending_research == [job_id]
            finish_research.set()

            async def answered():
                events = await app.session_events(client, "bounded-history", status.last_seq)
                return any(e.kind == "assistant" and "Two competitors" in e.text for e in events)

            await eventually(answered)
            await handle.signal("close")
            await handle.result()
            runs.add((await handle.describe()).run_id)

            continued = []
            for run_id in runs:
                run = client.get_workflow_handle(handle.id, run_id=run_id)
                history = await run.fetch_history()
                await assert_replays(run)
                for event in history.events:
                    if event.HasField("workflow_execution_continued_as_new_event_attributes"):
                        payload = event.workflow_execution_continued_as_new_event_attributes.input.payloads[0]
                        state = json.loads(payload.data)["state"]
                        continued.append(state)
                        assert serialized_size(state) <= SESSION_STATE_BYTES
                        assert serialized_size(state["messages"]) <= RECENT_CONTEXT_BYTES
                        assert serialized_size(state["events"]) <= EVENT_BYTES
                        assert len(state["timers"]) == 1
                        _assert_tool_pairs(state["messages"])
            assert continued, "the test must cross an actual Continue-As-New boundary"

    assert all(serialized_size(request) <= MODEL_REQUEST_BYTES for request in requests)
    for request in requests:
        _assert_tool_pairs(request.messages)
    openings = [m["content"] for m in requests[-1].messages if isinstance(m["content"], str)]
    assert not any(text.startswith("Turn 0:") for text in openings)
    assert any(text.startswith("Turn 11:") for text in openings)
    ids = [f"session-bounded-history/message-message-{index}" for index in range(12)]
    assert len(store.interactions(ids)) == 12


@pytest.mark.parametrize("boundary", ["model", "tool", "approval"])
async def test_oversized_results_fail_before_recording_without_retries(client, settings, store, monkeypatch, boundary):
    calls = 0

    class OversizedModel(FakeModel):
        async def complete(self, request):
            nonlocal calls
            if request.purpose == "session" and boundary == "model":
                calls += 1
                return ModelResponse("end_turn", [{"type": "text", "text": "x" * ACTIVITY_RESULT_BYTES}], "test")
            return await super().complete(request)

    if boundary == "tool":
        original = ToolExecutor.execute

        async def oversized_tool(self, call):
            nonlocal calls
            if call.name == "get_weekly_briefing":
                calls += 1
                return ToolResult(call.tool_use_id, "x" * ACTIVITY_RESULT_BYTES)
            return await original(self, call)

        monkeypatch.setattr(ToolExecutor, "execute", oversized_tool)
    store.upsert_report("too-large", boundary, "Large report", "x" * APPROVAL_REPORT_BYTES)
    text = "When is my weekly briefing?" if boundary == "tool" else "Please share my report with dana@example.com"
    async with running_workers(client, settings, OversizedModel()):
        await app.start_session(client, settings, f"oversized-{boundary}", boundary)
        handle = app.session_handle(client, f"oversized-{boundary}")
        await app.send_session_message(client, f"oversized-{boundary}", "request", text)

        async def failed():
            events = await app.session_events(client, f"oversized-{boundary}")
            return next((e for e in events if e.kind == "turn_failed"), None)

        failure = await eventually(failed)
        assert "payload budget" in failure.text
        assert (await app.session_status(client, f"oversized-{boundary}")).pending_approvals == []
        assert store.outbox(boundary) == []
        await handle.signal("close")
        await handle.result()
        history = await handle.fetch_history()
        assert all(len(event.SerializeToString()) < ACTIVITY_RESULT_BYTES for event in history.events)
        await assert_replays(handle)
    assert calls == (0 if boundary == "approval" else 1)
    assert store.get_report("too-large")["body"] == "x" * APPROVAL_REPORT_BYTES


async def test_backpressure_rejects_new_work_and_retains_accepted_messages(client, settings, store, workers):
    user = "bounded-backlog"
    store.upsert_report("pending-report", user, "Report", "Exact report.")
    await app.start_session(client, settings, user, user)
    handle = app.session_handle(client, user)
    await app.send_session_message(client, user, "share", "Please share my report with dana@example.com")

    async def approval():
        pending = (await app.session_status(client, user)).pending_approvals
        return pending[0] if pending else None

    grant = await eventually(approval)
    accepted = []
    for index in range(20):
        message_id = f"correction-{index}"
        try:
            await app.send_session_message(client, user, message_id, f"Correction {index}: " + "x" * 12000)
            accepted.append(message_id)
        except WorkflowUpdateFailedError as err:
            assert "Pending session work" in str(err.cause)
            break
    else:
        pytest.fail("a bounded backlog must refuse excess work before accepting it")
    assert accepted
    with pytest.raises(WorkflowUpdateFailedError):
        await app.send_session_message(client, user, "too-long-id" * 30, "hello")
    with pytest.raises(WorkflowUpdateFailedError):
        await app.send_session_message(client, user, "too-long-message", "x" * (20 * 1024))
    await app.decide_approval(client, user, grant.approval_id, grant.digest, False)
    await handle.signal("close")
    await handle.result()
    ids = [f"session-{user}/message-{message_id}" for message_id in ["share", *accepted]]
    assert len(store.interactions(ids)) == len(ids)
    assert store.outbox(user) == []
    await assert_replays(handle)


async def test_an_oversized_active_turn_fails_without_dropping_tool_pairs(client, settings, store, monkeypatch):
    requests = []
    oversized_turn = True

    class RepeatingTools(FakeModel):
        async def complete(self, request):
            if request.purpose == "session":
                requests.append(copy.deepcopy(request))
                if oversized_turn:
                    return _tool_calls(request.messages, [("get_weekly_briefing", {})])
            return await super().complete(request)

    original = ToolExecutor.execute

    async def large_tool(self, call):
        if call.name == "get_weekly_briefing":
            return ToolResult(call.tool_use_id, "x" * 60000)
        return await original(self, call)

    monkeypatch.setattr(ToolExecutor, "execute", large_tool)
    async with running_workers(client, settings, RepeatingTools()):
        await app.start_session(client, settings, "active-budget", "active-budget")
        handle = app.session_handle(client, "active-budget")
        await app.send_session_message(client, "active-budget", "large-turn", "Please check.")

        async def failed():
            return next((e for e in await app.session_events(client, "active-budget") if e.kind == "turn_failed"), None)

        failure = await eventually(failed)
        assert "Active agent context" in failure.text
        assert 1 < len(requests) < 12
        oversized_turn = False
        await app.send_session_message(client, "active-budget", "next-turn", "hello")

        async def recovered():
            return next((e for e in await app.session_events(client, "active-budget") if e.kind == "assistant"), None)

        assert (await eventually(recovered)).text == "Noted: hello"
        assert all(serialized_size(request) <= MODEL_REQUEST_BYTES for request in requests)
        for request in requests:
            _assert_tool_pairs(request.messages)
        await handle.signal("close")
        await handle.result()
        await assert_replays(handle)


async def test_close_during_rollover_source_drain_stays_closed(settings, monkeypatch):
    started, resume = threading.Event(), threading.Event()
    original = AppStore.record_interaction

    def delayed_record(self, *args):
        started.set()
        assert resume.wait(10), "test did not release the source write"
        return original(self, *args)

    monkeypatch.setattr(AppStore, "record_interaction", delayed_record)
    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=shutil.which("temporal"),
        dev_server_extra_args=["--dynamic-config-value", "limit.historyCount.suggestContinueAsNew=12"],
    ) as env:
        client = env.client
        async with running_workers(client, settings):
            await app.start_session(client, settings, "close-during-drain", "close-during-drain")
            handle = app.session_handle(client, "close-during-drain")
            initial_run = (await handle.describe()).run_id
            try:
                await app.send_session_message(client, "close-during-drain", "hello", "hello")
                assert await asyncio.to_thread(started.wait, 5)

                async def replied():
                    return next(
                        (e for e in await app.session_events(client, "close-during-drain") if e.kind == "assistant"),
                        None,
                    )

                await eventually(replied)
                await handle.signal("close")

                async def closed():
                    return (await app.session_status(client, "close-during-drain")).closed

                assert await eventually(closed)
            finally:
                resume.set()
            assert await handle.result() == "closed"
            assert (await handle.describe()).run_id == initial_run
            assert (await app.session_status(client, "close-during-drain")).closed
            history = await handle.fetch_history()
            assert len(history.events) > 12
            await assert_replays(handle)
