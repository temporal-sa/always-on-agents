"""Only the reviewed note should reach the covering SA and the account model."""

import asyncio
import json
import uuid

import httpx

from always_on_agents import transcript
from always_on_agents.sa import client as receiver
from always_on_agents.web import sa
from always_on_agents.web.server import create_app
from always_on_agents.workflows.sa import WorkloadWorkflow

from .conftest import assert_replays, completed_turn, running_workers
from .fake_model import _text


async def test_private_note_to_current_sa_survives_retries(client, settings, store, monkeypatch):
    # The test server also hosts the normal Fernbridge walkthrough on its own queues.
    def isolated_id(account, work):
        return f"{settings.interactive_queue}-{account}-{work}"

    monkeypatch.setattr(receiver, "workflow_id", isolated_id)
    monkeypatch.setattr(sa, "workflow_id", isolated_id)
    handle = client.get_workflow_handle(isolated_id("account-fernbridge", "support"))
    mail = completed_turn(
        1, id="personal-message", source="mail", sender="private@fixture.test", text="Private email body"
    )
    transcript.record(store, "personal-owner", mail, {})
    private = [mail["text"], mail["sender"], mail["id"], "personal-owner"]
    path = "/api/assistant/personal-owner/follow-up"
    body = {
        "source_id": "event:" + mail["id"],
        "viewer": "casey",
        "workload": "support",
        "event_id": str(uuid.uuid4()),
        "note": "pause reminders",
    }
    calls = []

    class NoteModel:
        async def complete(self, request):
            message = request.messages[0]["content"]
            assert not any(word in message for word in private)
            context = json.loads(message)
            assert context["workload_id"] == "support"
            calls.append(context["reviewed_note"])
            if calls[-1] == "Check coverage":
                await handle.signal(WorkloadWorkflow.demo_clock, "2027-01-13T10:00:00-08:00")
            return _text(
                json.dumps(
                    {
                        "next_step": "Check with Lee against opine/discovery-1.",
                        "actions": [{"action": "Confirm owner", "owner": "", "due_at": "", "existing_id": ""}],
                    }
                )
            )

    transport = httpx.ASGITransport(app=create_app(client, settings))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        async with running_workers(client, settings, NoteModel()):
            assert (await http.post(path, json=body | {"note": " "})).status_code == 422
            assert (await http.post(path, json=body | {"source_id": "missing"})).status_code == 404
            for viewer in ("jordan", "ren"):
                assert (await http.post(path, json=body | {"viewer": viewer})).status_code == 403
            before = (await http.get("/api/sa/casey")).json()
            results = await asyncio.gather(http.post(path, json=body), http.post(path, json=body))
            for result in results:
                assert result.raise_for_status().json() == {"viewer": "casey", "workload": "support", "answered": True}
        async with running_workers(client, settings, NoteModel()):
            assert (await http.post(path, json=body)).is_success
            assert (await http.post(path, json=body | {"note": "Changed text"})).status_code == 409
            assert calls == [body["note"]]
            after = (await http.get("/api/sa/casey")).json()
            assert after["actions"] == before["actions"] and after["rules"] == before["rules"]
            assert len(after["proposals"]) == len(after["answers"]) == 1
            assert "Check with Lee" in after["answers"][0]["reply"]
            assert not any(word in json.dumps(after) for word in private)
            for endpoint in ("/api/sa/jordan", "/api/sa/casey?workload=orders"):
                assert not (await http.get(endpoint)).json()["answers"]
            changed = body | {"event_id": str(uuid.uuid4()), "note": "Check coverage"}
            assert (await http.post(path, json=changed)).status_code == 409
            assert not (await http.get("/api/sa/jordan")).json()["answers"]
            assert not (await http.get("/api/sa/casey")).json()["answers"]
            history = b"".join(e.SerializeToString() for e in (await handle.fetch_history()).events)
            assert not any(word.encode() in history for word in [*private, body["note"], changed["note"]])
            await assert_replays(handle)
