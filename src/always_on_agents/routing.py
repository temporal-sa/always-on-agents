"""Choose a model inside an Activity. Temporal still owns the retry schedule."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
from typing import TYPE_CHECKING

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .config import ModelRoute, ModelTarget
from .domain import ModelRequest, ModelResponse

if TYPE_CHECKING:
    from .llm import ModelClient
    from .store import AppStore

# Leave time to record a stalled request before the five-minute Activity expires.
MODEL_TIMEOUT_SECONDS = 240

# SDK clients classify permanent HTTP errors as non-retryable. A malformed tool
# call or a rejected proposal can be retryable without being a provider outage.
TRANSIENT = {"RateLimitError", "APIStatusError", "APIConnectionError", "APITimeoutError"}


def _failure_key(info: activity.Info | None, request: ModelRequest, route: ModelRoute) -> str | None:
    """Scope a failure to this model step of this Activity, including standalone runs."""
    if info is None or route.fallback is None:
        return None
    if not request.log_key.strip():
        raise ApplicationError(
            "A model route with a backup needs a stable log_key for each step.",
            type="MissingModelStep",
            non_retryable=True,
        )
    identity = [
        info.namespace,
        info.workflow_run_id,
        info.activity_run_id,
        info.activity_id,
        request.purpose,
        request.log_key,
        str(route.primary),
        str(route.fallback),
    ]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


class ModelRouter:
    def __init__(self, routes: dict[str, ModelRoute], clients: dict[ModelTarget, ModelClient], store: AppStore):
        self.routes, self.clients, self.store = routes, clients, store

    async def complete(self, request: ModelRequest) -> ModelResponse:
        route = self.routes.get(request.purpose)
        if route is None:
            raise ApplicationError("Unknown model purpose.", type="InvalidModelPurpose", non_retryable=True)

        info = activity.info() if activity.in_activity() else None
        attempt = info.attempt if info else 1
        key = _failure_key(info, request, route)
        target = await self._select_target(route, key, attempt)

        details = {
            "purpose": request.purpose,
            "provider": target.provider,
            "model": target.model,
            "fallback": target != route.primary,
        }
        await asyncio.to_thread(self.store.log_op, "model_call", request.log_key, attempt, json.dumps(details))
        try:
            response = await self._invoke(target, request)
        except ApplicationError as err:
            if key and not err.non_retryable and err.type in TRANSIENT:
                await asyncio.to_thread(self.store.log_op, "model_unavailable", key, attempt, f"{target} · {err.type}")
            # Preserve the provider's retry-after and the Activity's attempt budget.
            raise

        if response.stop_reason in {"end_turn", "tool_use"}:
            # Providers can resolve aliases or use their own fallback internally.
            details["model"] = response.model or target.model
            await asyncio.to_thread(self._record_response, request.log_key, attempt, details)
        return response

    async def _select_target(self, route: ModelRoute, key: str | None, attempt: int) -> ModelTarget:
        if route.fallback is None or key is None or attempt <= 1:
            return route.primary

        # A whole-turn Activity can repeat because a later tool failed.
        # Switch only if this model step failed on the previous attempt.
        unavailable = await asyncio.to_thread(self.store.model_unavailable, key, attempt - 1)
        return route.fallback if unavailable else route.primary

    def _record_response(self, log_key: str, attempt: int, details: dict) -> None:
        """A missing receipt should never repeat a paid model call."""
        try:
            self.store.log_op("model_response", log_key, attempt, json.dumps(details))
        except sqlite3.Error:
            logging.getLogger(__name__).warning("Could not record model response", exc_info=True)

    async def _invoke(self, target: ModelTarget, request: ModelRequest) -> ModelResponse:
        try:
            async with asyncio.timeout(MODEL_TIMEOUT_SECONDS):
                return await self.clients[target].complete(request)
        except TimeoutError as exc:
            raise ApplicationError("Model call timed out.", type="APITimeoutError") from exc
