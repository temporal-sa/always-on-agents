"""The web API, end to end against a dev server and workers (with the test model double).

The Briefings and Memory views are read-only, so these tests start work the way
the assistant, the CLI, or a Schedule would, then check what the API shows.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from always_on_agents import app as agent_app
from always_on_agents import assistant, scheduling
from always_on_agents.agent.portfolio import calculate, example_snapshot
from always_on_agents.domain import ConsolidationInput, PoolConfig
from always_on_agents.web.server import create_app
from always_on_agents.workflows.memory import MemoryConsolidationWorkflow, consolidation_workflow_id

from .conftest import eventually
from .fake_model import FakeModel
from .test_workspace import FAST


@pytest.fixture
async def http(client, settings, workers):
    app = create_app(client=client, settings=settings)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        yield http


async def _json(http, method, url, **kwargs):
    response = await http.request(method, url, **kwargs)
    assert response.status_code == 200, response.text
    return response.json()


def _sse(text: str) -> list[tuple[str | None, str, dict]]:
    """Parse an SSE body into (id, event, data) tuples, skipping comments."""
    out = []
    for block in text.strip().split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line and not line.startswith(":"))
        if "data" in fields:
            out.append((fields.get("id"), fields.get("event", "message"), json.loads(fields["data"])))
    return out


async def test_page_and_config(http):
    page = await http.get("/")
    assert page.status_code == 200 and "Always-on Assistant" in page.text
    for module in ("app", "home", "ui", "session", "reports", "operations"):
        response = await http.get(f"/{module}.js")
        assert response.status_code == 200 and "javascript" in response.headers["content-type"]
    config = await _json(http, "GET", "/api/config")
    assert (config["model_provider"], config["model"]) == ("anthropic", "claude-opus-5-5")


async def test_personal_api_distinguishes_signal_receipt_from_worker_confirmation(settings, monkeypatch):
    client = Mock()
    app = create_app(client=client, settings=settings)
    submit = AsyncMock(side_effect=[None, False])
    monkeypatch.setattr(assistant, "submit_event", submit)
    monkeypatch.setattr(assistant, "assistant_view", AsyncMock(side_effect=TimeoutError))
    advice = "Could not confirm the decision. Refresh the conversation before retrying."
    monkeypatch.setattr(assistant, "review", AsyncMock(side_effect=TimeoutError(advice)))

    root = "/api/assistant/owner"
    event = {"event_id": "receipt", "source": "mail", "sender": "Sam", "text": "Updated quote"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        queued = await http.post(root + "/events", json=event)
        assert queued.status_code == 202 and queued.json() == {"inserted": None}
        duplicate = await http.post(root + "/events", json=event)
        assert duplicate.status_code == 200 and duplicate.json() == {"inserted": False}
        submit.assert_awaited_with(client, settings, "owner", **event)

        # A timeout cannot confirm a decision or justify inventing an empty conversation.
        decision = {"event_id": "draft", "digest": "reviewed", "approve": True}
        view = await http.get(root)
        assert view.status_code == 503 and "worker" in view.json()["detail"]
        review = await http.post(root + "/review", json=decision)
        assert review.status_code == 503 and review.json()["detail"] == advice


async def test_stop_targets_only_the_displayed_chat_turn(settings, monkeypatch):
    client = Mock()
    interrupt = AsyncMock(side_effect=[True, False, TimeoutError])
    monkeypatch.setattr(assistant, "interrupt", interrupt)
    app = create_app(client=client, settings=settings)
    path = "/api/assistant/owner/interrupt"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        assert (await http.post(path, json={"event_id": ""})).status_code == 422
        interrupt.assert_not_awaited()
        for stopping in (True, False):
            response = await http.post(path, json={"event_id": "original"})
            assert response.status_code == 200 and response.json() == {"stopping": stopping}
            interrupt.assert_awaited_with(client, settings, "owner", "original")
        assert (await http.post(path, json={"event_id": "original"})).status_code == 503


async def test_briefings_view(http, client, settings, store):
    # The assistant and the weekly Schedule start briefings; the view only reads them.
    turn_id = "turn-web-alice-1"
    await (await agent_app.start_turn(client, settings, "web-alice", turn_id)).result()
    assert await scheduling.schedule_briefing(client, "web-alice", "now1", task_queue=settings.scheduled_queue)

    async def job_done():
        jobs = await _json(http, "GET", "/api/users/web-alice/scheduled")
        return jobs if jobs and jobs[0]["status"] == "COMPLETED" else None

    jobs = await eventually(job_done)
    assert jobs[0]["activity_id"] == "briefing-web-alice-now1"
    assert jobs[0]["result"]["report_id"] == "briefing-web-alice-now1"

    reports = await _json(http, "GET", "/api/users/web-alice/reports")
    assert {r["report_id"] for r in reports} == {turn_id, "briefing-web-alice-now1"}
    body = await _json(http, "GET", f"/api/reports/{turn_id}")
    assert body["body"].startswith("# Weekly briefing")
    store.upsert_report("session-web-alice-s1/turn-3", "web-alice", "From chat", "# From chat")
    assert (await _json(http, "GET", "/api/reports/session-web-alice-s1%2Fturn-3"))["title"] == "From chat"
    assert len(await _json(http, "GET", "/api/users/web-alice/outbox")) == 2
    runs = await _json(http, "GET", "/api/users/web-alice/turns")
    assert [r["turn_id"] for r in runs] == [turn_id]


async def test_weekly_schedule_view(http, client, settings):
    assert (await _json(http, "GET", "/api/users/web-bob/weekly"))["exists"] is False

    await scheduling.set_weekly_briefing_schedule(
        client, "web-bob", task_queue=settings.scheduled_queue, day="tue", at="06:45", time_zone="Europe/Berlin"
    )
    weekly = await _json(http, "GET", "/api/users/web-bob/weekly")
    assert weekly["exists"] and weekly["when"] == "Tuesdays at 06:45" and weekly["time_zone"] == "Europe/Berlin"
    assert len(weekly["next_runs"]) == 3
    await scheduling.cancel_weekly_briefing_schedule(client, "web-bob")
    assert (await _json(http, "GET", "/api/users/web-bob/weekly"))["exists"] is False


async def test_portfolio_chat_and_read_only_view(http, store):
    user, session = "web-portfolio", "web-portfolio-session"
    await _json(http, "POST", "/api/sessions", json={"user": user, "session_id": session})

    async def ask(text, mid):
        await _json(http, "POST", f"/api/sessions/{session}/messages", json={"text": text, "client_message_id": mid})

        async def idle():
            return not (await _json(http, "GET", f"/api/sessions/{session}/status"))["turn_running"]

        await eventually(idle)

    await ask("Check my portfolio now", "p1")

    async def saved():
        view = await _json(http, "GET", f"/api/users/{user}/portfolio")
        return view if view["checks"] and view["checks"][0]["finding"] else None

    view = await eventually(saved)
    assert view["source"]["synthetic"] and view["checks"][0]["finding"]["urgency"] == "routine"
    assert store.outbox(user) == []
    await ask("Check my portfolio every hour", "p2")
    assert len((await _json(http, "GET", f"/api/users/{user}/portfolio"))["schedules"]) == 2
    await ask("Send my portfolio summary now", "p3")

    async def delivered():
        return store.outbox(user)

    assert "Since the last report" in (await eventually(delivered))[0]["body"]
    await ask("Show my portfolio", "p4")
    await ask("Cancel my portfolio schedule", "p5")
    assert (await _json(http, "GET", f"/api/users/{user}/portfolio"))["schedules"] == []
    assert (await http.post(f"/api/users/{user}/portfolio", json={})).status_code == 405
    await _json(http, "POST", f"/api/sessions/{session}/close")


async def test_briefings_and_memory_are_read_only(http):
    for path in ("turns", "scheduled", "weekly", "weekly/trigger", "feedback", "consolidate", "retry-publication"):
        response = await http.post(f"/api/users/web-x/{path}", json={})
        assert response.status_code in (404, 405), path


async def test_portfolio_view_reports_failed_analysis(http, client, settings, store, monkeypatch):
    from temporalio.client import WorkflowFailureError
    from temporalio.exceptions import ApplicationError

    original = FakeModel.complete

    async def fail_analysis(self, request):
        if request.purpose == "portfolio":
            raise ApplicationError("Analysis rejected", non_retryable=True)
        return await original(self, request)

    monkeypatch.setattr(FakeModel, "complete", fail_analysis)
    await agent_app.ensure_pool(client, settings, FAST)
    check = await agent_app.start_portfolio_check(client, settings, "web-failed", "web-failed-check")
    with pytest.raises(WorkflowFailureError):
        await check.result()
    view = await _json(http, "GET", "/api/users/web-failed/portfolio")
    assert view["checks"][0]["finding"] is None
    assert view["checks"][0]["execution"]["status"] == "FAILED"
    assert store.outbox("web-failed") == []


async def test_portfolio_view_separates_saved_finding_cleanup_and_delivery(http, client, settings, store):
    user = "web-independent"
    store.set_portfolio_source(user, example_snapshot("urgent"))
    store.set_fault("snapshot_workspace", 100)
    store.set_fault("deliver", 100)
    await agent_app.ensure_pool(client, settings, FAST)
    check = await agent_app.start_portfolio_check(client, settings, user, "web-independent-check")

    async def retrying_delivery():
        view = await _json(http, "GET", f"/api/users/{user}/portfolio")
        if not view["checks"]:
            return None
        entry = view["checks"][0]
        return entry if entry.get("alert_delivery", {}).get("retrying") else None

    entry = await eventually(retrying_delivery)
    assert entry["finding"]["urgency"] == "urgent"
    assert entry["execution"]["status"] == "RUNNING"
    assert entry["execution"]["pending"][0]["activity"] == "snapshot_workspace"
    assert entry["alert_delivery"]["status"] == "RUNNING"
    assert store.outbox(user) == []
    await check.terminate()
    await client.get_workflow_handle(entry["alert_delivery"]["workflow_id"]).terminate()
    entry = (await _json(http, "GET", f"/api/users/{user}/portfolio"))["checks"][0]
    assert entry["execution"]["status"] == "TERMINATED"
    assert entry["finding"]["urgency"] == "urgent"  # failed cleanup does not erase saved work
    assert entry["alert_delivery"]["status"] == "TERMINATED"


async def test_portfolio_view_marks_missing_execution_history_unknown(http, store):
    store.pin_portfolio_check("history-no-longer-retained", "web-old", {"snapshot": example_snapshot()})
    entry = (await _json(http, "GET", "/api/users/web-old/portfolio"))["checks"][0]
    assert entry["execution"]["status"] == "UNKNOWN"


async def test_pending_portfolio_check_is_visible_before_analysis(http, client, settings, store):
    user = "web-delayed-portfolio"
    handle = await agent_app.start_portfolio_check(client, settings, user, "custom-check-id", delay=timedelta(hours=1))

    async def visible():
        checks = (await _json(http, "GET", f"/api/users/{user}/portfolio"))["checks"]
        return checks[0] if checks else None

    entry = await eventually(visible)
    assert entry["check_id"] == handle.id
    assert entry["execution"]["starts_at"]
    assert entry["finding"] is None and not store.portfolio_checks(user)
    await handle.terminate()


def test_portfolio_calculation_rejects_infinite_results():
    snapshot = example_snapshot()
    snapshot["positions"][0]["quantity"] = 1e308
    with pytest.raises(ValueError, match="position value and price change must be finite"):
        calculate(snapshot)


async def test_session_approval_and_stream_resume(http, store):
    store.upsert_report("r1", "web-carol", "Weekly briefing", "# Weekly briefing")
    session = await _json(http, "POST", "/api/sessions", json={"user": "web-carol", "session_id": "web-carol-s1"})
    assert session["workflow_id"] == "session-web-carol-s1"
    assert (
        await http.post("/api/sessions", json={"user": "web-other-user", "session_id": "web-carol-s1"})
    ).status_code == 409

    accepted = await _json(
        http,
        "POST",
        "/api/sessions/web-carol-s1/messages",
        json={"text": "Share my report with dana@example.com", "client_message_id": "m1"},
    )
    assert accepted["disposition"] == "started"

    async def pending():
        status = await _json(http, "GET", "/api/sessions/web-carol-s1/status")
        return status["pending_approvals"][0] if status["pending_approvals"] else None

    approval = await eventually(pending)
    wrong = await http.post(
        "/api/sessions/web-carol-s1/approvals",
        json={"approval_id": approval["approval_id"], "digest": "nope", "approve": True},
    )
    assert wrong.status_code == 409 and "Digest" in wrong.json()["detail"]
    conflict = await http.post(
        "/api/sessions/web-carol-s1/messages", json={"text": "Different work", "client_message_id": "m1"}
    )
    assert conflict.status_code == 409 and "already used" in conflict.json()["detail"]
    decided = await _json(
        http,
        "POST",
        "/api/sessions/web-carol-s1/approvals",
        json={"approval_id": approval["approval_id"], "digest": approval["digest"], "approve": True},
    )
    assert decided == {"status": "approved"}

    async def replied():
        status = await _json(http, "GET", "/api/sessions/web-carol-s1/status")
        return not status["turn_running"] and not status["pending_approvals"]

    await eventually(replied)
    await _json(http, "POST", "/api/sessions/web-carol-s1/close")

    # The stream ends once the session is closed and idle, so it can be read whole.
    full = _sse((await asyncio.wait_for(http.get("/api/sessions/web-carol-s1/events"), 15)).text)
    session_events = [(int(i), d) for i, e, d in full if e == "session"]
    kinds = [d["kind"] for _, d in session_events]
    assert kinds[:4] == ["session_started", "message_accepted", "turn_started", "approval_requested"]
    assert "approval_approved" in kinds and "assistant" in kinds and kinds[-1] == "session_closed"
    requested = next(d for _, d in session_events if d["kind"] == "approval_requested")
    assert requested["data"]["tool"] == "share_report"
    assert requested["data"]["input"]["recipient"] == "dana@example.com"

    # A reconnecting browser sends Last-Event-ID and gets only what it missed.
    resumed = _sse(
        (await asyncio.wait_for(http.get("/api/sessions/web-carol-s1/events", headers={"Last-Event-ID": "4"}), 15)).text
    )
    assert [int(i) for i, e, _ in resumed if e == "session"] == [s for s, _ in session_events if s > 4]
    reset = _sse((await http.get("/api/sessions/web-carol-s1/events", headers={"Last-Event-ID": "5000"})).text)
    assert reset[0][:2] == ("0", "reset")
    assert [int(i) for i, e, _ in reset if e == "session"] == [s for s, _ in session_events]

    shares = [m for m in await _json(http, "GET", "/api/users/web-carol/outbox") if m["channel"].startswith("share:")]
    assert len(shares) == 1


async def test_memory_view(http, client, settings):
    await agent_app.record_interaction(client, settings, "web-dave", "Lead with decisions.", batch_size=1)

    async def published():
        memory = await _json(http, "GET", "/api/users/web-dave/memory")
        return memory if memory["revision"] == 1 else None

    memory = await eventually(published)
    assert memory["notes"][0]["text"] == "User preference: Lead with decisions."
    assert memory["workflow"]["status"] == "COMPLETED"
    assert memory["workflow"]["published_revisions"] == [1]


async def test_memory_view_distinguishes_noop_and_interrupted_publication(http, client, settings, store):
    noop = await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id="web-noop", flush_now=True),
        id=consolidation_workflow_id("web-noop"),
        task_queue=settings.background_queue,
    )
    await noop.result()
    memory = await _json(http, "GET", "/api/users/web-noop/memory")
    assert memory["workflow"]["status"] == "COMPLETED"
    assert memory["workflow"]["published_revisions"] == []

    store.record_interaction("web-interrupted", "Lead with decisions.", "web-interrupted-ix")
    waiting = await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id="web-interrupted", pending_count=1, batch_size=7, max_wait_seconds=300),
        id=consolidation_workflow_id("web-interrupted"),
        task_queue=settings.background_queue,
    )

    async def batching():
        view = await _json(http, "GET", "/api/users/web-interrupted/memory")
        state = view["workflow"]["state"]
        return state if state["status"] == "batching" else None

    state = await eventually(batching)
    assert state["batch_size"] == 7
    assert datetime.fromisoformat(state["batch_deadline"]) - datetime.fromisoformat(
        state["first_pending_at"]
    ) == timedelta(minutes=5)
    await waiting.terminate()
    memory = await _json(http, "GET", "/api/users/web-interrupted/memory")
    assert memory["workflow"]["status"] == "TERMINATED"
    assert "published_revisions" not in memory["workflow"]
    assert memory["revision"] == 0 and memory["unprocessed"] == 1


async def test_stuck_publication_is_retried_from_its_alert(http, client, store, settings):
    store.set_fault("publish_memory", 100)
    store.record_interaction("web-gus", "Keep it short.", "ix-web-gus-1")
    handle = await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id="web-gus", batch_size=1, max_publish_attempts=1),
        id=consolidation_workflow_id("web-gus"),
        task_queue=settings.background_queue,
        start_signal="interaction_recorded",
        start_signal_args=["ix-web-gus-1"],
    )

    async def retryable():
        alerts = await _json(http, "GET", "/api/alerts")
        return alerts[0] if alerts and alerts[0]["can_retry"] else None

    alert = await eventually(retryable)
    assert alert["kind"] == "memory_publication_failed"
    store.clear_faults()  # the operator fixes the database, then retries from the alert
    assert await _json(http, "POST", f"/api/alerts/{alert['id']}/retry-publication") == {"signaled": True}
    assert (await handle.result()).revisions_published == [1]
    assert (await _json(http, "GET", "/api/alerts"))[0]["can_retry"] is False

    # A new proposal on the same Workflow ID has its own alert and Run ID.
    store.set_fault("publish_memory", 100)
    store.record_interaction("web-gus", "Include the deadline.", "ix-web-gus-2")
    next_run = await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id="web-gus", batch_size=1, max_publish_attempts=1),
        id=consolidation_workflow_id("web-gus"),
        task_queue=settings.background_queue,
        start_signal="interaction_recorded",
        start_signal_args=["ix-web-gus-2"],
    )
    new_alert = await eventually(retryable)
    assert new_alert["id"] != alert["id"]
    store.clear_faults()
    stale = await http.post(f"/api/alerts/{alert['id']}/retry-publication")
    assert stale.status_code == 409 and store.current_memory("web-gus")[0] == 1
    assert await _json(http, "POST", f"/api/alerts/{new_alert['id']}/retry-publication") == {"signaled": True}
    assert (await next_run.result()).revisions_published == [2]


async def test_workspace_through_the_api(http):
    assert (await _json(http, "GET", "/api/pool"))["running"] is False
    await _json(http, "POST", "/api/pool", json={"target_ready": 1, "tick_seconds": 1})
    await _json(http, "POST", "/api/workspaces/web-erin-ws/open", json={"idle_seconds": 5})

    async def active():
        ws = await _json(http, "GET", "/api/workspaces/web-erin-ws")
        return ws if ws.get("stage") == "active" else None

    await eventually(active)
    await _json(http, "POST", "/api/workspaces/web-erin-ws/files", json={"name": "notes.md", "text": "hello"})
    ws = await _json(http, "GET", "/api/workspaces/web-erin-ws")
    assert ws["files"] == [{"name": "notes.md", "text": "hello"}]
    text = "x" * 4000 + "\nthe remainder"
    await _json(http, "POST", "/api/workspaces/web-erin-ws/files", json={"name": "notes.md", "text": text})
    preview = (await _json(http, "GET", "/api/workspaces/web-erin-ws"))["files"][0]
    assert preview["truncated"] and preview["text"] == text[:4000]
    await _json(http, "POST", "/api/workspaces/web-erin-ws/finish")

    async def released():
        ws = await _json(http, "GET", "/api/workspaces/web-erin-ws")
        return ws if ws["stage"] == "released" else None

    assert (await eventually(released))["latest_snapshot"]


async def test_workspace_view_does_not_read_the_successors_files(http, client, settings):
    await agent_app.ensure_pool(client, settings, PoolConfig(max_vms=1, target_ready=1, tick_seconds=1))

    async def opened(name):
        url = f"/api/workspaces/{name}"
        await _json(http, "POST", url + "/open", json={"idle_seconds": 30})

        async def active():
            value = await _json(http, "GET", url)
            return value if value["stage"] == "active" else None

        return await eventually(active)

    before = await opened("web-ended")
    await client.get_workflow_handle("workspace-web-ended").terminate()
    after = await opened("web-successor")
    assert after["vm_id"] == before["vm_id"]
    await _json(http, "POST", "/api/workspaces/web-successor/files", json={"name": "current.md", "text": "current"})
    previous = await _json(http, "GET", "/api/workspaces/web-ended")
    assert previous["status"] == "TERMINATED"
    assert previous["stage"] == "terminated" and previous["files"] == []


async def test_operations_and_validation(http):
    faults = await _json(http, "POST", "/api/faults", json={"point": "write_report", "count": 2, "mode": "error"})
    assert faults == [{"name": "write_report", "remaining": 2, "mode": "error"}]
    assert await _json(http, "DELETE", "/api/faults") == []
    assert isinstance(await _json(http, "GET", "/api/ops?limit=5"), list)

    assert (await http.get("/api/users/bad%20user/reports")).status_code == 400
    assert (await http.post("/api/faults", json={"point": "x", "mode": "explode"})).status_code == 400
    bad_file = await http.post("/api/workspaces/ws/files", json={"name": "../escape", "text": "x"})
    assert bad_file.status_code == 400
    assert (await http.get("/api/reports/does-not-exist")).status_code == 404
    assert (await http.post("/api/alerts/999/retry-publication")).status_code == 404
