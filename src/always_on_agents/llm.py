"""Build one model client per target and route each Activity request by purpose.

Each client accepts the same Claude Messages conversation and returns a
ModelResponse. Adapters translate to the provider's format at the edge.

Temporal owns retries. Disabling SDK retries avoids multiplying API
calls inside each Activity attempt. A provider's retry-after header becomes the
next_retry_delay on the ApplicationError.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

import httpx
from temporalio.exceptions import ApplicationError

from .config import ModelTarget, Settings
from .domain import ModelRequest, ModelResponse
from .routing import ModelRouter
from .store import AppStore

FALLBACK_BETA = "server-side-fallback-2026-07-01"
# Server-side fallbacks aren't offered on Bedrock, so the SDK's client-side
# middleware retries a refused request on this model instead.
BEDROCK_FALLBACK_MODEL = "anthropic.claude-opus-4-8"
# Bedrock API keys; without one, the Bedrock client signs requests with AWS credentials.
BEDROCK_API_KEY_VARS = ("AWS_BEARER_TOKEN_BEDROCK", "ANTHROPIC_AWS_API_KEY")

# agent(constraint): llm_openai.py writes OpenAI reasoning items into the conversation as
# blocks of this type, and ClaudeModel drops them. Change both together.
OPENAI_REASONING = "openai_reasoning"


class ModelClient(Protocol):
    async def complete(self, request: ModelRequest) -> ModelResponse: ...


def build_model(settings: Settings, store: AppStore, client: ModelClient | None = None) -> ModelClient:
    """All built-in Activities share the router. Tests can inject a single isolated model."""
    clients = {
        target: client if client is not None else provider_model(settings, target) for target in settings.model_targets
    }
    return ModelRouter(settings.model_routes, clients, store)


def provider_model(settings: Settings, target: ModelTarget | None = None) -> ModelClient:
    target = target or ModelTarget(settings.model_provider, settings.model_id)
    if target.provider == "bedrock":
        return ClaudeModel.on_bedrock(target.model)
    if target.provider == "openai":
        from .llm_openai import OpenAIModel  # local import: llm_openai imports this module

        return OpenAIModel(target.model)
    if target.provider == "ollama":
        from .llm_ollama import OllamaModel

        return OllamaModel(target.model, settings.ollama_url)
    return ClaudeModel(target.model)


async def verify_model_access(settings: Settings) -> str:
    """Check each selected provider before polling. No inference or model downloads."""
    verified = []
    local = None
    for target in settings.model_targets:
        if target.provider == "openai":
            name = await _verify_openai(target.model)
        elif target.provider == "bedrock":
            name = _verify_bedrock(target.model)
        elif target.provider == "ollama":
            if local is None:
                local = await _installed_models(settings.ollama_url)
            if target.model not in local and f"{target.model}:latest" not in local:
                raise SystemExit(f"{target.model} is not installed locally. Check 'ollama list' and AGENT_OLLAMA_URL.")
            name = str(target)
        else:
            name = await _verify_claude_api(target.model)
        verified.append(name)
    return ", ".join(verified)


async def _installed_models(url: str) -> set[str]:
    try:
        async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
            response = await client.get(url + "/api/tags")
            response.raise_for_status()
            return {item["name"] for item in response.json()["models"] if not item.get("remote_host")}
    except (httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
        raise SystemExit("Could not list local models. Start Ollama and check AGENT_OLLAMA_URL.") from exc


def _lookup_error(provider: str, model_id: str, err: Exception) -> SystemExit:
    """Give a setup hint without exposing the provider's response body."""
    status = getattr(err, "status_code", None)
    if status == 401:
        return SystemExit(f"{provider} rejected the credentials. Check {provider.upper()}_API_KEY.")
    if status == 403:
        return SystemExit(f"{provider} denied access to {model_id!r}. Check model and key permissions.")
    if status == 404:
        return SystemExit(f"{provider} model {model_id!r} is unavailable. Check the model ID and account access.")
    if status == 429:
        return SystemExit(f"{provider} rate limited the model lookup. Try again later.")
    if status:
        return SystemExit(f"{provider} could not verify {model_id!r} (HTTP {status}). Check the model ID and retry.")
    return SystemExit(f"Could not reach {provider}. Check your network and retry.")


async def _verify_claude_api(model_id: str) -> str:
    import anthropic

    try:
        async with anthropic.AsyncAnthropic(max_retries=0, timeout=10) as client:
            model = await client.models.retrieve(model_id)
    except anthropic.APIError as err:
        raise _lookup_error("Anthropic", model_id, err) from None
    except (TypeError, anthropic.AnthropicError):
        raise SystemExit(
            "For Claude, set ANTHROPIC_API_KEY in .env or run `ant auth login`. "
            "For OpenAI alone, set OPENAI_API_KEY and remove any explicit Claude routes."
        ) from None
    if getattr(model, "lifecycle", None) == "retired":
        raise SystemExit(f"Anthropic retired {model_id!r}. Choose an active Claude model.")
    return model.display_name


def _verify_bedrock(model_id: str) -> str:
    # The Bedrock endpoint has no free model lookup, so this checks what can be
    # checked locally: the AWS libraries, a region, and some credentials.
    try:
        import boto3
    except ImportError as err:
        raise SystemExit("Bedrock needs the AWS libraries: run `uv sync --extra bedrock`.") from err
    has_api_key = any(os.environ.get(v) for v in BEDROCK_API_KEY_VARS)
    if not has_api_key and boto3.Session().get_credentials() is None:
        raise SystemExit("No AWS credentials. Set AWS_BEARER_TOKEN_BEDROCK, or sign in with the AWS CLI.")
    try:
        client = ClaudeModel.on_bedrock(model_id)
    except Exception as err:  # the SDK raises AnthropicError when no region is set
        raise SystemExit(f"Can't use Amazon Bedrock: {err}") from err
    return f"{model_id} on Amazon Bedrock ({client.endpoint})"


async def _verify_openai(model_id: str) -> str:
    import openai

    try:
        async with openai.AsyncOpenAI(max_retries=0, timeout=10) as client:
            model = await client.models.retrieve(model_id)
    except openai.APIError as err:
        raise _lookup_error("OpenAI", model_id, err) from None
    except openai.OpenAIError:
        raise SystemExit("Set OPENAI_API_KEY in .env (see .env.example).") from None
    return f"{model.id} on OpenAI"


def retry_delay(value: str | None) -> timedelta | None:
    """Honor a Retry-After delay or HTTP date. Bad headers leave backoff to Temporal."""
    if not value:
        return None
    try:
        delay = timedelta(seconds=float(value))
    except (ValueError, OverflowError):
        try:
            delay = parsedate_to_datetime(value) - datetime.now(UTC)
        except (TypeError, ValueError, OverflowError):
            return None
    return delay if timedelta(0) < delay <= timedelta(days=365) else None


def api_error(sdk: Any, err: Exception, service: str) -> ApplicationError:
    """Classify an SDK error for Temporal: retry what can succeed later, fail the rest.

    SDK errors can echo credentials or user data. Temporal serializes the
    exception chain, so callers also suppress the original error with ``from None``.
    """
    name = type(err).__name__
    if isinstance(err, (sdk.AuthenticationError, sdk.PermissionDeniedError, sdk.NotFoundError, sdk.BadRequestError)):
        return ApplicationError(
            f"{service} rejected the request (HTTP {err.status_code}).", type=name, non_retryable=True
        )
    if isinstance(err, sdk.RateLimitError):
        if getattr(err, "code", None) == "insufficient_quota":
            # OpenAI's out-of-credit error is a 429 too, but waiting won't fix it.
            return ApplicationError(f"{service} quota exhausted.", type="InsufficientQuota", non_retryable=True)
        delay = retry_delay(err.response.headers.get("retry-after"))
        return ApplicationError(f"{service} rate limited the request.", type="RateLimitError", next_retry_delay=delay)
    if isinstance(err, sdk.APIStatusError):
        retryable = err.status_code >= 500 or err.status_code in (408, 409)
        return ApplicationError(
            f"{service} returned HTTP {err.status_code}.", type="APIStatusError", non_retryable=not retryable
        )
    # Connection errors and timeouts: the next attempt may well get through.
    return ApplicationError(f"Could not reach the {service}.", type=name)


# ---------------------------------------------------------------------------
# Claude, on the Claude API or Amazon Bedrock
# ---------------------------------------------------------------------------


class ClaudeModel:
    def __init__(self, model_id: str, client: Any = None, *, server_fallbacks: bool = True) -> None:
        import anthropic

        self._anthropic = anthropic
        # Credentials resolve from ANTHROPIC_API_KEY or an `ant auth login` profile.
        self._client = client or anthropic.AsyncAnthropic(max_retries=0)
        self._model = model_id
        self._server_fallbacks = server_fallbacks

    @classmethod
    def on_bedrock(cls, model_id: str) -> ClaudeModel:
        """Claude on Amazon Bedrock, through Anthropic's Bedrock (Mantle) client.

        Same Messages API, so everything else in this class is shared. The
        region comes from AWS_REGION, and credentials from AWS_BEARER_TOKEN_BEDROCK
        or the standard AWS chain (environment, profile, SSO).
        """
        import anthropic

        client = anthropic.AsyncAnthropicBedrockMantle(
            max_retries=0,
            middleware=[anthropic.BetaRefusalFallbackMiddleware([{"model": BEDROCK_FALLBACK_MODEL}])],
        )
        return cls(model_id, client, server_fallbacks=False)

    @property
    def endpoint(self) -> str:
        return str(self._client.base_url)

    async def complete(self, request: ModelRequest) -> ModelResponse:
        a = self._anthropic
        output_config: dict[str, Any] = {"effort": request.effort}
        if request.output_schema:
            output_config["format"] = {"type": "json_schema", "schema": request.output_schema}
        kwargs: dict[str, Any] = {
            "model": self._model,
            "max_tokens": request.max_tokens,
            "system": request.system,
            "messages": _claude_messages(request.messages),
            "output_config": output_config,
        }
        if self._server_fallbacks:
            # If a safety classifier declines, the API re-runs the request on
            # Anthropic's recommended fallback model inside the same call.
            kwargs["betas"] = [FALLBACK_BETA]
            kwargs["fallbacks"] = "default"
        if request.tools:
            kwargs["tools"] = request.tools
        try:
            response = await self._client.beta.messages.create(**kwargs)
        except a.APIError as err:
            raise api_error(a, err, "Claude API") from None
        return ModelResponse(
            stop_reason=response.stop_reason or "end_turn",
            content=[block.to_dict() for block in response.content],
            model=response.model,
            input_tokens=response.usage.input_tokens,
            output_tokens=response.usage.output_tokens,
        )


def _claude_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The conversation without OpenAI reasoning blocks, which Claude can't read.

    They are there only if the provider changed partway through a conversation.
    """
    kept = []
    for message in messages:
        content = message["content"]
        if isinstance(content, list):
            content = [b for b in content if b.get("type") != OPENAI_REASONING]
            if not content:
                continue
        kept.append({**message, "content": content})
    return kept
