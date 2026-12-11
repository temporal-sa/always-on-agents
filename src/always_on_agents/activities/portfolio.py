"""Portfolio analysis, saved findings, and delivery through application systems."""

from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from ..agent.messages import check_stop_reason, final_text
from ..agent.portfolio import calculate
from ..domain import ModelRequest, PortfolioDeliveryInput, PortfolioFindingInput, PortfolioWork
from ..llm import ModelClient
from ..store import AppStore
from .heartbeat import heartbeating


def validate_finding(raw: str, symbols: set[str]) -> dict[str, Any]:
    try:
        finding = json.loads(raw)
        if set(finding) != {"headline", "summary", "urgency", "symbols"}:
            raise ValueError("unexpected finding fields")
        for field, limit in (("headline", 200), ("summary", 2000)):
            if not isinstance(finding[field], str) or not 1 <= len(finding[field].strip()) <= limit:
                raise ValueError(f"invalid {field}")
        if finding["urgency"] not in ("routine", "urgent"):
            raise ValueError("invalid urgency")
        if not isinstance(finding["symbols"], list) or not finding["symbols"] or not set(finding["symbols"]) <= symbols:
            raise ValueError("finding must cite known symbols")
        return finding
    except (ValueError, TypeError, KeyError) as err:
        raise ApplicationError(f"invalid portfolio finding: {err}", type="InvalidFinding") from err


class PortfolioActivities:
    def __init__(self, store: AppStore, model: ModelClient) -> None:
        self._store, self._model = store, model

    @activity.defn
    def prepare_portfolio_check(self, work: PortfolioWork) -> dict[str, Any]:
        """Pin inputs and run analysis code in the restored workspace before inference."""
        revision, notes = self._store.current_memory(work.user_id)
        recent = self._store.portfolio_checks(work.user_id, limit=5)
        check = self._store.pin_portfolio_check(
            work.check_id,
            work.user_id,
            {
                "snapshot": self._store.portfolio_source(work.user_id),
                "memory_revision": revision,
                "memory": [n.__dict__ for n in notes],
                "previous_findings": [c["finding"] for c in recent if c["finding"]],
                "delivered_messages": self._store.outbox(work.user_id)[-5:],
            },
        )
        context = check["context"]
        context["analysis"] = calculate(context["snapshot"])
        key = hashlib.sha256(work.check_id.encode()).hexdigest()[:20]
        # Stable filenames make retries safe. These data files survive recycling
        # only because the Workflow records a snapshot before releasing the VM.
        self._store.write_workspace_files(
            work.vm_id,
            {
                f"input-{key}.json": json.dumps(context["snapshot"], indent=2),
                f"analysis-{key}.json": json.dumps(context["analysis"], indent=2),
            },
            f"{work.owner_run_id or work.check_id}/prepare-{work.check_id}",
            work.owner_run_id,
        )
        self._store.log_op("portfolio:prepare", work.check_id, activity.info().attempt)
        return context

    @activity.defn
    async def assess_portfolio(self, request: ModelRequest) -> str:
        """One real model call, with validation inside the same retry boundary."""
        await asyncio.to_thread(self._store.log_op, "portfolio:model", request.log_key, activity.info().attempt)
        await asyncio.to_thread(self._store.maybe_fail, "model_call")
        async with heartbeating(lambda: request.log_key):
            response = await self._model.complete(request)
        check_stop_reason(response)
        context = json.loads(request.messages[0]["content"])
        raw = final_text(response.content)
        validate_finding(raw, {p["symbol"] for p in context["snapshot"]["positions"]})
        await asyncio.to_thread(self._store.maybe_fail, "after_model_call")
        return raw

    @activity.defn
    def save_portfolio_finding(self, request: PortfolioFindingInput) -> dict[str, Any]:
        self._store.maybe_fail("save_finding")
        work = request.work
        # The model Activity already validated this response; reuse its recorded
        # result on a storage failure, rather than run inference again.
        check = self._store.save_portfolio_finding(work.check_id, json.loads(request.model_output))
        key = hashlib.sha256(work.check_id.encode()).hexdigest()[:20]
        self._store.write_workspace_files(
            work.vm_id,
            {f"finding-{key}.json": json.dumps(check["finding"], indent=2)},
            f"{work.owner_run_id or work.check_id}/finding-{work.check_id}",
            work.owner_run_id,
        )
        self._store.log_op("portfolio:save", work.check_id, activity.info().attempt)
        return check

    @activity.defn
    def prepare_portfolio_summary(self, user_id: str, summary_id: str) -> list[str]:
        return self._store.prepare_portfolio_summary(summary_id, user_id)

    @activity.defn
    def deliver_portfolio(self, request: PortfolioDeliveryInput) -> bool:
        self._store.log_op("portfolio:delivery_attempt", request.message_id, activity.info().attempt)
        self._store.maybe_fail("deliver")
        sent = self._store.deliver_portfolio(request.user_id, request.kind, request.reference_id, request.message_id)
        self._store.maybe_fail("after_delivery")
        self._store.log_op(
            "portfolio:delivered", request.message_id, activity.info().attempt, "sent" if sent else "already covered"
        )
        return sent
