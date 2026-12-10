"""An approved send's recorded effect survives a lost Activity completion."""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime, timedelta

import pytest

from always_on_agents.agent.messages import approval_digest
from always_on_agents.agent.tools import ToolExecutor
from always_on_agents.domain import ApprovalGrant, ToolCall


@pytest.fixture
def clock(monkeypatch):
    class Clock(datetime):
        instant = datetime(2026, 1, 1, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.instant.astimezone(tz)

    monkeypatch.setattr("always_on_agents.store.datetime", Clock)
    return Clock


def _share(store, expires_at, approval_id="reviewed-share"):
    store.upsert_report("reviewed", "alice", "Reviewed report", "The exact approved content.")
    parameters = {
        "recipient": "dana@example.com",
        "note": "Please review.",
        "report": store.get_report("reviewed"),
    }
    return ToolCall(
        name="share_report",
        input=parameters,
        tool_use_id="share-1",
        user_id="alice",
        turn_id="session-alice/turn-1",
        approval=ApprovalGrant(approval_id, approval_digest("share_report", parameters), expires_at.isoformat()),
    )


async def test_lost_completion_reconciles_exact_share_after_approval_expiry(store, clock, monkeypatch):
    call = _share(store, clock.instant + timedelta(seconds=1))
    executor = ToolExecutor(store, None, "unused")
    deliver = store.deliver
    lose_result = True

    def commit_then_lose_completion(*args, **kwargs):
        nonlocal lose_result
        sent = deliver(*args, **kwargs)
        if lose_result:
            lose_result = False
            raise ConnectionError("Activity completion lost after the local provider committed")
        return sent

    monkeypatch.setattr(store, "deliver", commit_then_lose_completion)
    with pytest.raises(ConnectionError):
        await executor.execute(call)
    original_message = store.outbox("alice")
    assert len(original_message) == 1

    clock.instant += timedelta(seconds=2)
    result = await executor.execute(call)
    assert result.is_error is False
    assert json.loads(result.content)["duplicate"] is True
    assert store.outbox("alice") == original_message

    tampered = copy.deepcopy(call)
    tampered.input["recipient"] = "someone-else@example.com"
    result = await executor.execute(tampered)
    assert result.is_error and "does not cover" in result.content

    # Even a valid digest cannot reuse a delivery key for different content.
    tampered.approval.digest = approval_digest(tampered.name, tampered.input)
    result = await executor.execute(tampered)
    assert result.is_error and "different message" in result.content
    assert store.outbox("alice") == original_message


async def test_expired_fresh_approval_cannot_create_a_delivery(store, clock):
    call = _share(store, clock.instant - timedelta(seconds=1), approval_id="expired-fresh-share")
    result = await ToolExecutor(store, None, "unused").execute(call)
    assert result.is_error and "expired" in result.content
    assert store.outbox("alice") == []


def test_unapproved_delivery_retry_keeps_first_effect_even_if_body_was_recomputed(store):
    assert store.deliver("coarse-turn:delivery", "alice", "email", "First model result")
    assert not store.deliver("coarse-turn:delivery", "alice", "email", "Recomputed model result")
    assert [message["body"] for message in store.outbox("alice")] == ["First model result"]
