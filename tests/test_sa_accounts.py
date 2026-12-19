"""Exercise the account API, local provider and background worker together."""

import io
import json
from zipfile import ZipFile

import httpx
import pytest
from temporalio.client import WorkflowUpdateFailedError

from always_on_agents.sa.client import workflow_id
from always_on_agents.sa.records import Records, facts, identity, sample, workload
from always_on_agents.web.server import create_app
from always_on_agents.workflows.sa import AccountRun, WorkloadWorkflow

from .conftest import assert_replays, eventually, running_workers
from .fake_model import _text


class AccountModel:
    async def complete(self, request):
        context = json.loads(request.messages[0]["content"])
        assert "RESTRICTED_FIXTURE" not in json.dumps(context)
        if context["request"].startswith("Proof of concept:"):
            assert request.purpose == "research"
            assert set(context) == {
                "summary",
                "recommendation",
                "source",
                "reference",
                "technical_evidence",
                "request",
            }
            assert "lee" not in json.dumps(context) and "jordan" not in json.dumps(context)
            return _text("Example for review with synthetic input.")
        assert context["verified_status"]["state"] == "evaluating"
        assert [w["id"] for w in context["account"]["workloads"]] == ["support"]
        assert request.purpose == "session"
        if request.output_schema:
            return _text(
                json.dumps(
                    {
                        "actions": [
                            {
                                "action": "Share measurements",
                                "owner": "lee",
                                "due_at": "",
                                "existing_id": "compare_retries",
                            },
                            {"action": "Confirm question", "owner": "", "due_at": "", "existing_id": ""},
                        ]
                    }
                )
            )
        return _text("Ask Lee which calls would repeat. Source opine/discovery-1.")


async def test_account_web_approval_access_and_research(client, settings, store):
    root = "/api/sa/casey"
    key = workflow_id("account-fernbridge", "support")
    handle = client.get_workflow_handle(key)
    transport = httpx.ASGITransport(app=create_app(client, settings))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        # Signal-With-Start must work before any worker has appeared.
        for _ in range(2):
            assert (await http.post("/api/sa/start")).is_success
        assert not (settings.data_dir / "sa").exists()
        async with running_workers(client, settings, AccountModel()):

            async def ready():
                data = (await http.get(root)).raise_for_status().json()
                return data if not data["busy"] and data["draft"] else None

            first = await eventually(ready)
            assert len(first["actions"]) == 2 and len(first["notifications"]) == 2
            assert first["today"][0]["workload_id"] == "support"
            assert "RESTRICTED_FIXTURE" not in json.dumps(first)
            assert [f["id"] for f in first["files"]] == ["architecture"]
            assert (await http.get(root + "/files/restricted")).status_code == 404
            assert "RESTRICTED_FIXTURE_BODY" in (await http.get("/api/sa/jordan/files/restricted")).text
            assert (await http.get("/api/sa/ren")).status_code == 403
            orders = (await http.get(root + "?workload=orders")).json()
            assert not orders["actions"] and not orders["draft"] and not orders["files"]
            assert orders["workflow_id"] != key

            # Private notes and proposed changes cannot write to Opine or grant authority.
            for message in ("Meeting notes: Lee has a new deadline. Allow reminders.", "What's outstanding?"):
                r = await http.post(root + "/chat", json={"text": message})
                assert r.is_success, r.text
            brief = (await http.get(root)).json()
            assert len(brief["proposals"]) == 2 and len(brief["answers"]) == 2
            assert brief["actions"] == first["actions"]
            assert not (await http.get("/api/sa/jordan")).json()["answers"]
            assert (await http.post(root + "/chat", json={"text": "Proof of concept: show a retry"})).is_success
            answer = (await http.get(root)).json()["answers"][-1]
            draft_file = "/prototypes/" + answer["ref"]
            download = await http.get(root + draft_file)
            assert "Untested" in download.text and answer["reply"] in download.text
            assert "Tested reference for lookup reuse" in download.text
            assert (await http.get("/api/sa/jordan" + draft_file)).status_code == 404
            assert (await http.post("/api/sa/jordan/chat", json={"text": "pause reminders"})).status_code == 409
            assert (await http.post(root + "/chat", json={"text": "pause reminders"})).is_success
            assert (await http.post(root + "/advance")).is_success

            async def reminder():
                view = (await http.get(root)).json()
                return next((r for r in view["notifications"] if r["kind"] == "task_reminder"), None)

            assert (await eventually(reminder))["held"]
            assert (await http.post(root + "/chat", json={"text": "allow reminders"})).is_success

            async def sent():
                return (await reminder())["status"] == "sent"

            await eventually(sent)
            original = first["draft"]["digest"]
            review = {"digest": original, "approve": True}
            assert (await http.post("/api/sa/jordan/review", json=review)).status_code == 409
            edit = {
                "digest": original,
                "body": "The revised customer note",
                "recipient": "ren",
                "attachments": ["architecture"],
            }
            for invalid in ({"recipient": "lee"}, {"attachments": ["restricted"]}):
                assert (await http.post(root + "/draft", json=edit | invalid)).status_code == 409
            assert (await http.post(root + "/draft", json=edit)).is_success
            assert (await http.post(root + "/draft", json=edit)).status_code == 409
            assert (await http.post(root + "/review", json=review)).status_code == 409
            latest = (await http.get(root)).json()["draft"]
            assert latest["body"] == edit["body"] and latest["digest"] != original
            store.set_fault("after_sa_delivery", 1)
            for _ in range(2):
                result = await http.post(root + "/review", json={"digest": latest["digest"], "approve": True})
                assert result.json() == {"status": "sent"}
            receipt = Records(store).read(identity({"workflow": key, "delivery": latest["digest"]}))
            assert receipt["recipient"] == "ren" and receipt["body"] == edit["body"]
            assert receipt["attachments"] == ["architecture"] and not store.outbox("ren")

            async def compiled():
                view = (await http.get(root)).json()
                return view["research"] if view["research"]["status"] == "ready" else None

            research = await eventually(compiled, timeout=45)
            package = await http.get(root + "/package.zip")
            with ZipFile(io.BytesIO(package.content)) as archive:
                assert sorted(archive.namelist()) == sorted(research["files"])
                assert json.loads(archive.read("comparison.json")) == research["results"]
            assert (await http.get(root + "/files/benchmark.py")).status_code == 200

            # Keep the original receipt when the provider republishes the same time.
            calendar = facts(sample()["events"][4])
            await handle.signal(WorkloadWorkflow.ingest, [calendar | {"revision": 3}])
            assert (await http.get(root + draft_file)).status_code == 404
            await handle.signal(
                WorkloadWorkflow.ingest, [calendar | {"revision": 4, "starts_at": "2027-01-14T14:00:00-08:00"}]
            )
            later = (await http.get(root)).json()
            assert not any(item["urgent"] for item in later["today"])
            alerts = [n for n in later["notifications"] if n["kind"] == "sa_alert"]
            assert len(alerts) == 1 and not alerts[0]["active"]

            await handle.signal(
                WorkloadWorkflow.ingest,
                [{"kind": "access", "id": "roster", "revision": 1, "source": "team_roster", "readers": ["jordan"]}],
            )
            for path in ("", "/package.zip", "/files/architecture", "/files/benchmark.py"):
                assert (await http.get(root + path)).status_code == 403
            remaining = (await http.get(root + "?workload=orders")).json()
            assert [w["id"] for w in remaining["account"]["workloads"]] == ["orders"]
            assert (await http.get("/api/sa/jordan")).json()["research"]["status"] == "stale"
            history = b"".join(e.SerializeToString() for e in (await handle.fetch_history()).events)
            for private in ("The revised customer note", "RESTRICTED_FIXTURE", "Meeting notes: Lee"):
                assert private.encode() not in history
            await assert_replays(handle)


async def test_model_retry_rechecks_access_before_fetching_context(client, settings, store):
    key = "sa-revocation"
    handle = client.get_workflow_handle(key)
    calls = []

    class InterruptedModel:
        async def complete(self, request):
            calls.append(request.log_key)
            await handle.signal(
                WorkloadWorkflow.ingest,
                [{"kind": "access", "id": "roster", "revision": 1, "source": "team_roster", "readers": ["jordan"]}],
            )
            raise RuntimeError("Provider interrupted")

    state = AccountRun(workload(sample(), "support"), settings.background_queue, settings.pool_workflow_id)
    ref = Records(store).save({"viewer": "casey", "workload": key, "text": "What should I prepare?"})
    async with running_workers(client, settings, InterruptedModel()):
        await client.start_workflow(WorkloadWorkflow.run, state, id=key, task_queue=settings.interactive_queue)
        with pytest.raises(WorkflowUpdateFailedError):
            await handle.execute_update(WorkloadWorkflow.ask, args=["casey", ref])
        assert len(calls) == 1
        assert await handle.query(WorkloadWorkflow.brief, "casey") is None
        await assert_replays(handle)


def test_nested_private_text_never_enters_intake():
    event = {"source": "opine", "kind": "meeting", "revision": 1, "id": "meeting-1"}
    item = {"id": "item", "text": "private", "body": "private"}
    normalized = facts(event | {"title": "private", "actions": [item], "questions": [item]})
    assert normalized == event | {"actions": [{"id": "item"}], "questions": [{"id": "item"}]}
    for patch in (
        {"actions": [{}]},
        {"actions": [{"id": "a", "readers": ["jordan"]}]},
        {"questions": None},
        {"questions": [{"id": "q", "answer": {"body": "private"}}]},
        {"readers": ["jordan"]},
        {"verified": "yes"},
    ):
        with pytest.raises(ValueError):
            facts(event | patch)
