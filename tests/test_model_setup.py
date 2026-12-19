"""Key-only startup, through the actual SDK clients. No network calls to providers."""

import json
import os
import shutil
import subprocess
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import anthropic
import httpx
import httpx2
import openai
import pytest
from temporalio.common import RetryPolicy
from temporalio.worker import Worker

from always_on_agents.activities.agent import AgentActivities
from always_on_agents.config import PURPOSES, Settings, load_dotenv
from always_on_agents.domain import ModelRequest
from always_on_agents.llm import build_model, verify_model_access
from always_on_agents.web.server import create_app

from .test_openai_model import _response, _text

ROOT = Path(__file__).parents[1]


@pytest.fixture(autouse=True)
def clean_model_settings():
    with patch.dict(os.environ):
        for name in list(os.environ):
            if name.startswith(("AGENT_", "OPENAI_", "ANTHROPIC_")):
                del os.environ[name]
        yield


@pytest.mark.parametrize(
    ("claude", "openai_key", "provider", "backup"),
    [
        ("", "", "anthropic", None),  # Preserve local Claude sign-in.
        ("fake-ant", "", "anthropic", None),
        ("", "fake-oai", "openai", None),
        ("fake-ant", "fake-oai", "anthropic", "openai"),
    ],
)
def test_example_needs_only_keys(tmp_path, claude, openai_key, provider, backup):
    template = (ROOT / ".env.example").read_text()
    env = tmp_path / "test.env"
    env.write_text(
        template.replace("ANTHROPIC_API_KEY=", f"ANTHROPIC_API_KEY={claude}").replace(
            "OPENAI_API_KEY=", f"OPENAI_API_KEY={openai_key}"
        )
    )
    load_dotenv(env)
    settings = Settings.from_env()
    assert settings.model_provider == provider
    assert set(settings.model_routes) == set(PURPOSES)
    assert "fake-" not in repr(settings)
    for route in settings.model_routes.values():
        assert route.primary.provider == provider
        assert (route.fallback.provider if route.fallback else None) == backup


def test_explicit_routes_keep_their_provider_boundaries(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-ant")
    monkeypatch.setenv("OPENAI_API_KEY", "fake-oai")
    monkeypatch.setenv("AGENT_CLAUDE_MODEL", "custom-claude")
    monkeypatch.setenv("AGENT_OPENAI_MODEL", "custom-openai")
    assert [t.model for t in Settings.from_env().model_targets] == ["custom-claude", "custom-openai"]
    monkeypatch.setenv("AGENT_ROUTE_RESEARCH", "openai/technical")
    settings = Settings.from_env()
    assert settings.model_routes["research"].primary.model == "technical"
    assert all(r.fallback is None for r in settings.model_routes.values())
    monkeypatch.delenv("AGENT_ROUTE_RESEARCH")
    for provider in ("anthropic", "openai", "ollama", "bedrock"):
        monkeypatch.setenv("AGENT_MODEL_PROVIDER", provider)
        assert [t.provider for t in Settings.from_env().model_targets] == [provider]


def test_launcher_creates_a_private_file_once(tmp_path):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    launcher = shutil.copy(ROOT / "scripts/run-local.sh", scripts)
    # Stop at dependency setup. No servers or external tools run in this test.
    for tool in ("uv", "temporal"):
        path = tmp_path / tool
        path.write_text("#!/bin/sh\nexit 42\n")
        path.chmod(0o700)

    def setup(keys):
        result = subprocess.run(
            ["bash", "-x", launcher, "--setup"],
            input=keys,
            text=True,
            capture_output=True,
            env={"PATH": f"{tmp_path}:/usr/bin:/bin"},
            timeout=10,
        )
        assert "fake-" not in result.stdout + result.stderr
        return result.returncode

    env = tmp_path / ".env"
    assert setup("\n\n") == 1 and not env.exists()
    assert setup("\nfake-oai\n") == 42
    assert env.stat().st_mode & 0o777 == 0o600
    assert setup("fake-ant\n\n") == 1
    load_dotenv(env)
    assert Settings.from_env().model_provider == "openai"


async def test_keys_to_sdk_to_temporal_retry(client, settings, store, monkeypatch):
    """Verify both models, fail one Claude call, and let Temporal dispatch the retry."""
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-ant")
    monkeypatch.setenv("OPENAI_API_KEY", "fake-oai")
    config = replace(Settings.from_env(), data_dir=settings.data_dir, interactive_queue=settings.interactive_queue)
    calls = []

    def handle(request):
        claude = request.url.host == "api.anthropic.com"
        if claude:
            assert (
                request.headers.get("x-api-key") == "fake-ant"
                or request.headers.get("authorization") == "Bearer fake-ant"
            )
        else:
            assert request.url.host == "api.openai.com"
            assert request.headers["authorization"] == "Bearer fake-oai"
        calls.append(request.url.path)
        if request.method == "GET":
            model = config.claude_model if claude else config.openai_model
            return httpx2.Response(200, json={"id": model, "display_name": model, "object": "model"})
        body = json.loads(request.content)
        assert body["model"] == (config.claude_model if claude else config.openai_model)
        if claude:
            return httpx2.Response(503, json={"type": "error", "error": {"type": "api_error", "message": "busy"}})
        return httpx2.Response(200, json=_response([_text("Recovered")]))

    def intercepted(constructor, transport):
        def connect(**kwargs):
            assert kwargs["max_retries"] == 0
            return constructor(http_client=transport(transport=httpx2.MockTransport(handle)), **kwargs)

        return connect

    monkeypatch.setattr(
        anthropic, "AsyncAnthropic", intercepted(anthropic.AsyncAnthropic, anthropic.DefaultAsyncHttpxClient)
    )
    monkeypatch.setattr(openai, "AsyncOpenAI", intercepted(openai.AsyncOpenAI, openai.DefaultAsyncHttpx2Client))
    await verify_model_access(config)
    assert calls == [f"/v1/models/{config.claude_model}", f"/v1/models/{config.openai_model}"]
    transport = httpx.ASGITransport(app=create_app(client, config))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        web = (await http.get("/api/config")).json()
        assert "fake-" not in json.dumps(web)
        assert all(r["provider"] == "anthropic" and r["fallback"]["provider"] == "openai" for r in web["model_routes"])
    activity = AgentActivities(store, build_model(config, store), client, config)
    async with Worker(client, task_queue=config.interactive_queue, activities=[activity.call_model]):
        job = await client.start_activity(
            AgentActivities.call_model,
            ModelRequest("session", "Answer", [{"role": "user", "content": "Question"}], log_key="sa/test"),
            id="key-only-setup",
            task_queue=config.interactive_queue,
            start_to_close_timeout=timedelta(seconds=10),
            heartbeat_timeout=timedelta(seconds=3),
            retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=2),
        )
        assert (await job.result()).content == [{"type": "text", "text": "Recovered"}]
    assert calls[2:] == ["/v1/messages", "/v1/responses"]
    assert "fake-" not in str(store.ops())
