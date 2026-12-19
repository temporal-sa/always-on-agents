"""ClaudeModel against a mock HTTP transport: request shape and error classification.

No network and no API key: the real Anthropic SDK builds and parses the
requests, and a mock transport plays the API.
"""

from __future__ import annotations

import json
from unittest.mock import Mock

import anthropic
import httpx2
import pytest
from temporalio.api.failure.v1 import Failure
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError

from always_on_agents.activities.sa import NOTES_SCHEMA
from always_on_agents.agent.personal import PLAN_SCHEMA
from always_on_agents.agent.portfolio import PORTFOLIO_OUTPUT_SCHEMA
from always_on_agents.agent.prompts import BRIEFING_TOOLS, MEMORY_OUTPUT_SCHEMA
from always_on_agents.domain import ModelRequest
from always_on_agents.llm import OPENAI_REASONING, ClaudeModel, _verify_claude_api

TEST_KEY = "sentinel-anthropic-key"
TOOL_USE_RESPONSE = {
    "id": "msg_1",
    "type": "message",
    "role": "assistant",
    "model": "claude-opus-5-5",
    "stop_reason": "tool_use",
    "stop_sequence": None,
    "usage": {"input_tokens": 120, "output_tokens": 40},
    "content": [
        {"type": "thinking", "thinking": "", "signature": "sig-abc"},
        {"type": "tool_use", "id": "toolu_1", "name": "read_memory", "input": {}},
    ],
}


def _client(handler) -> anthropic.AsyncAnthropic:
    return anthropic.AsyncAnthropic(
        api_key=TEST_KEY,
        max_retries=0,
        http_client=anthropic.DefaultAsyncHttpxClient(transport=httpx2.MockTransport(handler)),
    )


def _model(handler) -> ClaudeModel:
    return ClaudeModel("claude-opus-5-5", client=_client(handler))


async def test_missing_credentials_explain_both_key_options_and_profile(monkeypatch):
    monkeypatch.setattr(anthropic, "AsyncAnthropic", Mock(side_effect=TypeError("No authentication method")))
    with pytest.raises(SystemExit, match="ANTHROPIC_API_KEY.*ant auth login.*OPENAI_API_KEY"):
        await _verify_claude_api("claude-example")


@pytest.mark.parametrize("lifecycle", ["active", "retired"])
async def test_startup_checks_claude_availability_without_inference(monkeypatch, lifecycle):
    def handler(request):
        assert request.method == "GET" and request.url.path.endswith("/models/claude-example")
        return httpx2.Response(200, json={"id": "claude-example", "display_name": "Example", "lifecycle": lifecycle})

    client = _client(handler)
    monkeypatch.setattr(anthropic, "AsyncAnthropic", lambda **kwargs: client)
    if lifecycle == "retired":
        with pytest.raises(SystemExit, match="retired"):
            await _verify_claude_api("claude-example")
    else:
        assert await _verify_claude_api("claude-example") == "Example"


@pytest.mark.parametrize("status, hint", [(401, "ANTHROPIC_API_KEY"), (403, "permissions"), (404, "model ID")])
async def test_claude_setup_errors_are_actionable_and_private(monkeypatch, status, hint):
    client = _client(lambda request: httpx2.Response(status, json={"type": "error", "error": {"message": TEST_KEY}}))
    monkeypatch.setattr(anthropic, "AsyncAnthropic", lambda **kwargs: client)
    with pytest.raises(SystemExit, match=hint) as error:
        await _verify_claude_api("claude-example")
    assert TEST_KEY not in str(error.value)
    assert error.value.__suppress_context__ and error.value.__cause__ is None


async def test_request_shape_and_replayable_content():
    seen: dict = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["body"] = json.loads(request.content)
        seen["beta"] = request.headers.get("anthropic-beta", "")
        return httpx2.Response(200, json=TOOL_USE_RESPONSE)

    response = await _model(handler).complete(
        ModelRequest(
            purpose="briefing",
            system="sys",
            messages=[{"role": "user", "content": "hi"}],
            tools=BRIEFING_TOOLS,
        )
    )
    body = seen["body"]
    assert body["model"] == "claude-opus-5-5"
    assert body["fallbacks"] == "default"
    assert "server-side-fallback-2026-07-01" in seen["beta"]
    assert body["output_config"] == {"effort": "medium"}
    assert "thinking" not in body and "temperature" not in body
    assert [t["name"] for t in body["tools"]] == [t["name"] for t in BRIEFING_TOOLS]

    assert response.stop_reason == "tool_use"
    # Thinking blocks come back with their signature so they can be replayed unchanged.
    assert response.content[0] == {"type": "thinking", "thinking": "", "signature": "sig-abc"}
    assert response.content[1]["name"] == "read_memory"
    assert (response.input_tokens, response.output_tokens) == (120, 40)


@pytest.mark.parametrize(
    "purpose, schema",
    [
        ("personal", PLAN_SCHEMA),
        ("session", NOTES_SCHEMA),
        ("portfolio", PORTFOLIO_OUTPUT_SCHEMA),
        ("memory", MEMORY_OUTPUT_SCHEMA),
    ],
)
async def test_structured_output_schema_is_sent(purpose, schema):
    seen: dict = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["body"] = json.loads(request.content)
        reply = {**TOOL_USE_RESPONSE, "stop_reason": "end_turn", "content": [{"type": "text", "text": '{"notes": []}'}]}
        return httpx2.Response(200, json=reply)

    await _model(handler).complete(
        ModelRequest(
            purpose=purpose,
            system="s",
            messages=[{"role": "user", "content": "{}"}],
            output_schema=schema,
        )
    )
    assert seen["body"]["output_config"]["format"] == {"type": "json_schema", "schema": schema}


@pytest.mark.parametrize(
    ("status", "retryable"),
    [(400, False), (401, False), (404, False), (429, True), (500, True), (529, True)],
)
async def test_errors_are_classified_for_temporal_retries(status, retryable):
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            status,
            headers={"retry-after": "7"},
            json={"type": "error", "error": {"type": "x", "message": f"Rejected {TEST_KEY}"}},
        )

    with pytest.raises(ApplicationError) as err:
        await _model(handler).complete(
            ModelRequest(purpose="briefing", system="s", messages=[{"role": "user", "content": "hi"}])
        )
    assert err.value.non_retryable is (not retryable)
    failure = Failure()
    await DataConverter.default.encode_failure(err.value, failure)
    assert TEST_KEY.encode() not in failure.SerializeToString()
    assert not failure.HasField("cause")
    if status == 429:
        assert err.value.next_retry_delay is not None and err.value.next_retry_delay.total_seconds() == 7


async def test_openai_reasoning_is_not_sent_to_claude():
    """After a provider switch mid-conversation, OpenAI's reasoning blocks are dropped."""
    seen: dict = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["body"] = json.loads(request.content)
        return httpx2.Response(200, json=TOOL_USE_RESPONSE)

    await _model(handler).complete(
        ModelRequest(
            purpose="session",
            system="s",
            messages=[
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "content": [{"type": OPENAI_REASONING, "item": {}}, {"type": "text", "text": "Hey."}],
                },
                {"role": "assistant", "content": [{"type": OPENAI_REASONING, "item": {}}]},
                {"role": "user", "content": "again"},
            ],
        )
    )
    assert seen["body"]["messages"] == [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": [{"type": "text", "text": "Hey."}]},
        {"role": "user", "content": "again"},
    ]
