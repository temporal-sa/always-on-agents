"""Approval content and session identity remain stable across asynchronous work."""

from __future__ import annotations

import pytest
from temporalio.exceptions import WorkflowAlreadyStartedError

from always_on_agents import app

from .conftest import assert_replays, eventually


@pytest.mark.parametrize("replacement_id", ["original", "newer"])
async def test_share_approval_pins_content_even_if_report_changes(client, settings, store, workers, replacement_id):
    session_id = f"pinned-share-{replacement_id}"
    store.upsert_report("original", "pin-user", "Reviewed report", "Content the user reviewed.")
    await app.start_session(client, settings, session_id, "pin-user")
    await app.send_session_message(client, session_id, "share", "Share my report with dana@example.com")

    async def pending():
        status = await app.session_status(client, session_id)
        return status.pending_approvals[0] if status.pending_approvals else None

    approval = await eventually(pending)
    assert approval.input["report"]["report_id"] == "original"
    assert approval.input["report"]["body"] == "Content the user reviewed."
    store.upsert_report(replacement_id, "pin-user", "Unreviewed report", "Changed after approval was requested.")
    await app.decide_approval(client, session_id, approval.approval_id, approval.digest, True)

    async def shared():
        return [message for message in store.outbox("pin-user") if message["channel"] == "share:dana@example.com"]

    messages = await eventually(shared)
    assert len(messages) == 1
    assert "Content the user reviewed." in messages[0]["body"]
    assert "Changed after approval" not in messages[0]["body"]
    handle = app.session_handle(client, session_id)
    await handle.signal("close")
    await handle.result()
    await assert_replays(handle)


async def test_completed_session_id_cannot_restart_turn_and_effect_ids(client, settings, workers):
    await app.start_session(client, settings, "unique-session", "identity-user")
    await app.send_session_message(client, "unique-session", "m1", "hello")

    async def replied():
        return any(event.kind == "assistant" for event in await app.session_events(client, "unique-session"))

    await eventually(replied)
    handle = app.session_handle(client, "unique-session")
    await handle.signal("close")
    assert await handle.result() == "closed"
    with pytest.raises(WorkflowAlreadyStartedError):
        await app.start_session(client, settings, "unique-session", "identity-user")
    await app.start_session(client, settings, "new-session", "identity-user")
    await app.session_handle(client, "new-session").signal("close")
