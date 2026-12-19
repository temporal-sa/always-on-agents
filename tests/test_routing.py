"""Exercise route policy and Temporal's actual retry boundary without API credentials."""

import asyncio
import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from temporalio import activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from always_on_agents import llm, transcript
from always_on_agents.activities.agent import AgentActivities
from always_on_agents.assistant import assistant_view, submit_event
from always_on_agents.config import PURPOSES, ModelRoute, ModelTarget, Settings
from always_on_agents.domain import ModelRequest, ModelResponse
from always_on_agents.routing import ModelRouter
from always_on_agents.web.server import create_app

from .conftest import assert_replays, completed_turn, eventually, running_workers
from .fake_model import FakeModel, _text

ROUTE = ModelRoute.parse("ollama/small:latest,openai/large")
REQUEST = ModelRequest("research", "sensitive", [{"role": "user", "content": "private"}], log_key="task/verify")


def test_parse_and_default(monkeypatch):
    monkeypatch.setenv("AGENT_MODEL_PROVIDER", "ollama")
    monkeypatch.setenv("AGENT_OLLAMA_MODEL", "local:small")
    monkeypatch.setenv("AGENT_ROUTE_RESEARCH", "openai/reader, anthropic/writer")
    settings = Settings.from_env()
    assert settings.model_routes["personal"].primary == ModelTarget("ollama", "local:small")
    assert settings.model_routes["research"].fallback == ModelTarget("anthropic", "writer")
    assert len(settings.model_targets) == 3
    assert ModelRoute.parse("ollama/team/model:1").primary.model == "team/model:1"
    monkeypatch.setenv("AGENT_ROUTE_RESEACH", "openai/reader")
    with pytest.raises(ValueError, match="Unknown model route"):
        Settings.from_env()


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "openai",
        "openai/",
        "bad/foo",
        "anthropic/a,",
        "openai/a,openai/a",
        "openai/a,openai/b,openai/c",
        "ollama/test:cloud",
        "openai/https://bad.example",
    ],
)
def test_bad_routes_fail_at_startup(monkeypatch, bad):
    monkeypatch.setenv("AGENT_ROUTE_MEMORY", bad)
    with pytest.raises(ValueError, match="AGENT_ROUTE_MEMORY"):
        Settings.from_env()


@pytest.mark.parametrize(
    "address", ["https://remote.example", "http://localhost@evil.example", "http://127.0.0.1:444/a"]
)
def test_ollama_cannot_send_data_to_arbitrary_endpoints(address):
    with pytest.raises(ValueError):
        Settings(ollama_url=address)


async def test_only_referenced_models_are_checked_once(monkeypatch):
    local = AsyncMock(return_value={"small:latest"})
    remote = AsyncMock(return_value="large")
    monkeypatch.setattr(llm, "_installed_models", local)
    monkeypatch.setattr(llm, "_verify_openai", remote)
    monkeypatch.setattr(llm, "_verify_claude_api", AsyncMock(side_effect=AssertionError))
    config = Settings(routes={p: ROUTE for p in PURPOSES})
    await llm.verify_model_access(config)
    local.assert_awaited_once_with(config.ollama_url)
    remote.assert_awaited_once_with("large")
    local.return_value = set()
    with pytest.raises(SystemExit, match="not installed"):
        await llm.verify_model_access(config)


async def test_providers_are_selected_per_call_and_reused(settings, store, monkeypatch):
    settings = replace(settings, routes={"research": ROUTE})
    clients = {t: AsyncMock() for t in settings.model_targets}
    for target, provider in clients.items():
        provider.complete.return_value = _text(target.model)
    create = Mock(side_effect=lambda _, target: clients[target])
    monkeypatch.setattr(llm, "provider_model", create)
    model = llm.build_model(settings, store)
    calls = [replace(REQUEST, purpose=p) for p in PURPOSES]
    responses = await asyncio.gather(*(model.complete(r) for r in calls))
    assert create.call_count == 3
    assert [r.content[0]["text"] for r in responses] == [
        "small:latest" if p == "research" else settings.model_id for p in PURPOSES
    ]
    clients[ROUTE.fallback].complete.assert_not_called()
    assert "private" not in str(store.ops()) and "sensitive" not in str(store.ops())
    with pytest.raises(ApplicationError, match="Unknown model purpose"):
        await model.complete(replace(REQUEST, purpose="unrecognized"))


def router(store):
    primary, fallback = AsyncMock(), AsyncMock()
    primary.complete.return_value = _text("primary")
    fallback.complete.return_value = _text("backup")
    return (
        ModelRouter({"research": ROUTE}, {ROUTE.primary: primary, ROUTE.fallback: fallback}, store),
        primary,
        fallback,
    )


@pytest.fixture
def retry_env():
    """Pass the last heartbeat into the next simulated attempt, as Temporal does."""
    env = ActivityEnvironment()

    def record(*details):
        env.info = replace(env.info, heartbeat_details=details)

    env.on_heartbeat = record
    return env


@pytest.mark.parametrize(
    "failure",
    [
        ApplicationError("bad", type="APIStatusError", non_retryable=True),
        ApplicationError("forbidden", type="PermissionDeniedError", non_retryable=True),
        ApplicationError("out of credit", type="InsufficientQuota", non_retryable=True),
        ApplicationError("bad arguments", type="InvalidToolArguments"),
        ApplicationError("bad output", type="InvalidPlan"),
        asyncio.CancelledError(),
    ],
)
async def test_never_escalate_non_outages(store, failure):
    model, primary, backup = router(store)
    env = ActivityEnvironment()
    env.on_heartbeat = Mock()
    primary.complete.side_effect = failure
    with pytest.raises(type(failure)):
        await env.run(model.complete, REQUEST)
    env.on_heartbeat.assert_not_called()
    backup.complete.assert_not_called()


@pytest.mark.parametrize("reason", ["refusal", "max_tokens"])
async def test_terminal_model_decisions_pass_through(store, reason):
    model, primary, backup = router(store)
    primary.complete.return_value = ModelResponse(reason, [], "primary")
    assert (await model.complete(REQUEST)).stop_reason == reason
    assert not store.ops("model_response")
    backup.complete.assert_not_called()


async def test_failed_receipt_keeps_the_successful_response(store, monkeypatch):
    model, primary, backup = router(store)
    log_op = store.log_op

    def fail_receipt(op, *args):
        if op == "model_response":
            raise sqlite3.OperationalError("unavailable")
        log_op(op, *args)

    monkeypatch.setattr(store, "log_op", fail_receipt)
    response = await ActivityEnvironment().run(model.complete, REQUEST)
    assert response.content == _text("primary").content
    assert [row["op"] for row in store.ops()] == ["model_call"]
    primary.complete.assert_awaited_once_with(REQUEST)
    backup.complete.assert_not_called()


async def test_retry_is_scoped_to_run_step_and_prior_failure(store, retry_env):
    env = retry_env
    model, primary, backup = router(store)
    primary.complete.side_effect = ApplicationError(
        "retry", type="RateLimitError", next_retry_delay=timedelta(seconds=7)
    )
    with pytest.raises(ApplicationError) as failure:
        await env.run(model.complete, REQUEST)
    assert failure.value.next_retry_delay == timedelta(seconds=7)
    backup.complete.assert_not_called()
    # A replacement worker has only the heartbeat. Its operation log is unavailable.
    unavailable = Mock()
    unavailable.log_op.side_effect = sqlite3.OperationalError("offline")
    model, primary, backup = router(unavailable)
    first = env.info
    assert "private" not in str(first.heartbeat_details)
    env.info = replace(first, attempt=2, workflow_run_id="another-run")
    assert (await env.run(model.complete, REQUEST)).content == _text("primary").content
    env.info = replace(first, attempt=2)
    await env.run(model.complete, replace(REQUEST, log_key="task/draft"))
    assert primary.complete.await_count == 2
    assert (await env.run(model.complete, REQUEST)).content == _text("backup").content
    # A later save failure must not make a successful model call appear unavailable.
    env.info = replace(first, attempt=3)
    assert (await env.run(model.complete, REQUEST)).content == _text("primary").content
    backup.complete.assert_awaited_once_with(REQUEST)


async def test_progress_and_outages_on_other_routes_stay_on_primary(store, retry_env):
    model, primary, backup = router(store)
    primary.complete.side_effect = ApplicationError("unavailable", type="APIConnectionError")
    with pytest.raises(ApplicationError):
        await retry_env.run(model.complete, REQUEST)
    outage = retry_env.info.heartbeat_details
    primary.complete.side_effect = None
    retry_env.info = replace(retry_env.info, attempt=2, heartbeat_details=["model call 1"])
    await retry_env.run(model.complete, REQUEST)
    # A configuration edit must not redirect the previous worker's retry to a new provider.
    retry_env.info = replace(retry_env.info, heartbeat_details=outage)
    updated = ModelTarget("anthropic", "other")
    model.routes["research"] = ModelRoute(ROUTE.primary, updated)
    model.clients[updated] = backup
    await retry_env.run(model.complete, REQUEST)
    assert primary.complete.await_count == 3
    backup.complete.assert_not_called()


async def test_research_route_and_recovery_on_real_temporal(client, settings, store):
    class OneOutage(FakeModel):
        async def complete(self, request):
            if request.log_key.endswith("/verify") and activity.info().attempt == 1:
                raise ApplicationError("busy", type="APIConnectionError")
            answer = await super().complete(request)
            if request.log_key.endswith("/verify"):
                answer.model = "large-v2"
            return answer

    settings = replace(settings, routes={"research": ROUTE})
    user = "route-review"

    async def done():
        rows = (await assistant_view(client, settings, user))["timeline"]
        return rows if len(rows) == 2 and rows[-1]["status"] == "done" else None

    async with running_workers(client, settings, OneOutage()):
        await submit_event(
            client, settings, user, event_id="1", source="user", sender="Owner", text="Compare bids in the background"
        )
        rows = await eventually(done, timeout=35)
        assert rows[0]["model_route"]["provider"] == "anthropic"
        routes = {r["step"]: r for r in rows[-1]["research_routes"]}
        assert list(routes) == ["Draft", "Verification"]
        assert routes["Draft"]["provider"] == "ollama" and not routes["Draft"]["fallback"]
        assert routes["Verification"] == {
            "step": "Verification",
            "provider": "openai",
            "model": "large-v2",
            "attempt": 2,
            "purpose": "research",
            "fallback": True,
        }
        assert rows[-1]["model_route"]["purpose"] == "personal"
        key = transcript.task_key(user, "1")
        assert rows[-1]["research_workflow_id"] == f"assistant-research-{key}"
        assert [r["attempt"] for r in store.ops("model_call", key_prefix=f"research-{key}/draft")] == [1]
        assert [r["attempt"] for r in store.ops("model_call", key_prefix=f"research-{key}/verify")] == [1, 2]
        await assert_replays(client.get_workflow_handle(f"assistant-research-{key}"))
        await assert_replays(client.get_workflow_handle(f"assistant-{user}"))


async def test_whole_turn_retry_switches_only_the_failed_step(client, settings, store):
    class OutagesThenInvalidPlan(FakeModel):
        async def complete(self, request):
            attempt = activity.info().attempt
            if request.log_key.endswith("#1") and attempt in (1, 2):
                raise ApplicationError("busy", type="APIConnectionError")
            if request.log_key.endswith("#2") and attempt == 3:
                raise ApplicationError("invalid plan", type="InvalidPlan")
            return await super().complete(request)

    settings = replace(settings, routes={"briefing": ROUTE})
    async with running_workers(client, settings, OutagesThenInvalidPlan()):
        job = await client.start_activity(
            AgentActivities.run_briefing_turn,
            args=["owner"],
            id="route-multiple-steps",
            task_queue=settings.scheduled_queue,
            start_to_close_timeout=timedelta(minutes=1),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=4),
        )
        await job.result()
    calls = store.ops("model_call", key_prefix="route-multiple-steps")
    switches = [(row["attempt"], row["key"]) for row in calls if json.loads(row["detail"])["fallback"]]
    assert switches == [(2, "route-multiple-steps#1"), (3, "route-multiple-steps#1")]
    assert calls[-1]["attempt"] == 4


async def test_web_config_is_safe_and_recorded_routes_survive_config_edits(client, settings, store):
    settings = replace(settings, routes={"research": ROUTE})
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(client, settings)), base_url="http://test"
    ) as http:
        config = (await http.get("/api/config")).json()
        rows = {r["purpose"]: r for r in config["model_routes"]}
        assert set(rows) == set(PURPOSES)
        assert rows["research"]["fallback"] == {"provider": "openai", "model": "large"}
        assert settings.ollama_url not in json.dumps(config)
    transcript.record(store, "a", completed_turn(1, text="Question"), {})

    def archived():
        return transcript.view(store, "a", {"enabled": False}, [])["timeline"][0]

    store.log_op("model_call", transcript.task_key("a", "1"), 1, "personal")
    assert "model_route" not in archived()
    store.log_op(
        "model_response",
        transcript.task_key("a", "1"),
        2,
        json.dumps({"purpose": "personal", "provider": "ollama", "model": "old", "fallback": False}),
    )
    assert archived()["model_route"]["model"] == "old"


@pytest.mark.parametrize("value", [None, "not a delay", "NaN", "inf", "1e300", "-5", "0"])
def test_malformed_retry_after_uses_policy(value):
    assert llm.retry_delay(value) is None


def test_usable_retry_after():
    assert llm.retry_delay("7.5") == timedelta(seconds=7.5)
    date = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)
    assert timedelta(seconds=28) < llm.retry_delay(date) <= timedelta(seconds=30)


async def test_hung_request_and_backup_outage(store, monkeypatch, retry_env):
    async def hang(request):
        await asyncio.Event().wait()

    monkeypatch.setattr("always_on_agents.routing.MODEL_TIMEOUT_SECONDS", 0.05)
    env = retry_env
    model, primary, backup = router(store)
    primary.complete.side_effect = hang
    with pytest.raises(ApplicationError) as caught:
        await env.run(model.complete, REQUEST)
    assert caught.value.type == "APITimeoutError"
    env.info = replace(env.info, attempt=2)
    backup.complete.side_effect = ApplicationError("busy", type="APIConnectionError")
    with pytest.raises(ApplicationError):
        await env.run(model.complete, REQUEST)
    assert not store.ops("model_response")
    env.info = replace(env.info, attempt=3)
    backup.complete.side_effect = None
    await env.run(model.complete, REQUEST)
    primary.complete.assert_awaited_once()
    assert backup.complete.await_count == 2
    assert [row["attempt"] for row in store.ops("model_response")] == [3]


async def test_a_route_with_a_backup_needs_a_step_key_in_an_activity(store):
    model, primary, backup = router(store)
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(model.complete, replace(REQUEST, log_key=""))
    assert err.value.non_retryable and err.value.type == "MissingModelStep"
    primary.complete.assert_not_called()
    backup.complete.assert_not_called()


async def test_provider_http_failure_switches_clients_on_temporal_retry(store, retry_env):
    from always_on_agents.llm_ollama import OllamaModel

    calls = []
    route = ModelRoute.parse("ollama/large,ollama/small")

    def handle(request):
        name = json.loads(request.content)["model"]
        calls.append(name)
        if name == "large":
            return httpx.Response(503)
        return httpx.Response(200, json={"done": True, "model": "small:v2", "message": {"content": "Checked"}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        clients = {t: OllamaModel(t.model, "http://127.0.0.1", client) for t in (route.primary, route.fallback)}
        router = ModelRouter({"research": route}, clients, store)
        env = retry_env
        with pytest.raises(ApplicationError) as err:
            await env.run(router.complete, REQUEST)
        assert err.value.type == "APIStatusError" and not err.value.non_retryable
        assert calls == ["large"]
        env.info = replace(env.info, attempt=2)
        response = await env.run(router.complete, REQUEST)
        assert response.model == "small:v2"
    assert calls == ["large", "small"]
    assert [json.loads(row["detail"])["model"] for row in store.ops("model_response")] == ["small:v2"]
