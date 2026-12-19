"""Local coverage walkthrough. Demo SA selection is not authentication."""

from __future__ import annotations

import asyncio
import io
import re
import uuid
import zipfile
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from fastapi import HTTPException, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field, StrictBool

from .. import assistant
from ..sa.client import AFTER_DEADLINE, start_sample, workflow_id
from ..sa.records import Records, sample
from ..workflows.sa import WorkloadWorkflow
from .personal import _workflow_errors


class Question(BaseModel):
    text: str = Field(min_length=1, max_length=6000)


class FollowUp(BaseModel):
    event_id: uuid.UUID
    source_id: str = Field(min_length=1, max_length=512)
    workload: str = Field(min_length=1, max_length=80)
    viewer: str = Field(min_length=1, max_length=80)
    note: str = Field(min_length=1, max_length=3000)


class Review(BaseModel):
    digest: str
    approve: StrictBool


class Draft(BaseModel):
    digest: str
    recipient: str
    body: str = Field(min_length=1, max_length=5000)
    attachments: list[str] = Field(default_factory=list, max_length=10)


def _next_step(view: dict) -> str:
    for action in view["actions"]:
        if action["state"] == "open":
            return f"{(action['owner'] or 'Unassigned').title()} · {action['action'].replace('_', ' ')}"
    return "Review open questions" if any(q["state"] == "open" for q in view["questions"]) else "No outstanding actions"


def _package(records, view, viewer):
    if view["research"]["status"] != "ready":
        raise HTTPException(409, "Wait for a comparison of the current evidence.")
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as package:
        for name in view["research"]["files"]:
            package.writestr(name, records.file(view, viewer, name))
    return Response(
        output.getvalue(),
        media_type="application/zip",
        headers={"Content-Disposition": 'attachment; filename="retry-comparison.zip"', "Cache-Control": "no-store"},
    )


def register_sa_routes(api, client, settings, store, check_id):
    records = Records(store)
    account = sample()["account"]
    workloads = {w["id"]: w for w in account["workloads"]}

    def handle(work):
        if work not in workloads:
            raise HTTPException(404, "Workload unavailable.")
        return client().get_workflow_handle(workflow_id(account["id"], work))

    async def read(viewer, work):
        view = await handle(work).query(WorkloadWorkflow.brief, viewer, rpc_timeout=timedelta(seconds=5))
        if not view:
            raise HTTPException(403, "Access to this workload is unavailable.")
        return view

    @api.post("/api/sa/start")
    async def start():
        await start_sample(client(), settings)
        return {"started": True}

    @api.post("/api/assistant/{user}/follow-up")
    async def follow_up(user: str, request: FollowUp):
        note = request.note.strip()
        if not note:
            raise HTTPException(422, "Review the note to share with the covering SA.")
        viewer, work = request.viewer, request.workload
        target = handle(work)
        # Check the personal source locally. Only the reviewed text crosses into the account.
        with _workflow_errors(invalid=404):
            await assistant.organizer_source(client(), settings, check_id(user), request.source_id, store)
        await start_sample(client(), settings)
        view = await read(viewer, work)
        if viewer != view["current_sa"]:
            raise HTTPException(403, "Select the SA currently covering this workload in Accounts.")
        with _workflow_errors():
            ref = await asyncio.to_thread(records.follow_up, user, str(request.event_id), view, viewer, note)
        await target.execute_update(WorkloadWorkflow.ask, args=[viewer, ref, True])
        return {"viewer": viewer, "workload": work, "answered": True}

    @api.get("/api/sa/{viewer}")
    async def brief(viewer: str, response: Response, workload: str = "support"):
        response.headers["Cache-Control"] = "no-store"
        view = await read(viewer, workload)
        today = []
        visible = []
        for key, item in workloads.items():
            try:
                other = view if key == workload else await read(viewer, key)
            except HTTPException as err:
                if err.status_code == 403:
                    continue
                raise
            record = next(w for w in other["account"]["workloads"] if w["id"] == key)
            visible.append(record)
            today.append(
                {
                    "workload_id": key,
                    "name": item["name"],
                    "state": record["state"],
                    "next_step": _next_step(other),
                    "urgent": any(a["kind"] == "sa_alert" and a["active"] for a in other["notifications"]),
                }
            )
        now = datetime.fromisoformat(view["now"]).astimezone(ZoneInfo("America/Los_Angeles"))
        view["now"] = now.replace(second=0, microsecond=0).isoformat()
        view["can_advance"] = workload == "support" and now < datetime.fromisoformat(AFTER_DEADLINE)
        view["today"] = sorted(today, key=lambda row: not row["urgent"])
        view["account"]["workloads"] = visible
        return await asyncio.to_thread(records.render, view, viewer)

    @api.post("/api/sa/{viewer}/advance")
    async def advance(viewer: str, workload: str = "support"):
        view = await read(viewer, workload)
        if viewer != view["current_sa"] or workload != "support":
            raise HTTPException(403, "Use the covering SA in the support example.")
        await handle(workload).signal(WorkloadWorkflow.demo_clock, AFTER_DEADLINE)
        return {"advanced": True}

    @api.post("/api/sa/{viewer}/chat")
    async def chat(viewer: str, question: Question, workload: str = "support"):
        view = await read(viewer, workload)
        text = question.text.strip()
        if not text:
            raise HTTPException(422, "Ask a question or change a standing permission.")
        # Only exact, direct owner commands can change standing permissions.
        rule = re.fullmatch(r"(pause|allow|stop|resume) (reminders|ae requests)[.!]?", text.lower())
        if rule:
            name = "task_reminder" if rule[2] == "reminders" else "ae_request"
            enabled = rule[1] in {"allow", "resume"}
            await handle(workload).execute_update(WorkloadWorkflow.rule, args=[viewer, name, enabled])
            return {"rule": name, "enabled": enabled}
        ref = await asyncio.to_thread(
            records.save, {"viewer": viewer, "workload": view["workflow_id"], "text": text, "id": uuid.uuid4().hex}
        )
        await handle(workload).execute_update(WorkloadWorkflow.ask, args=[viewer, ref])
        return {"answered": True}

    @api.post("/api/sa/{viewer}/research")
    async def compare(viewer: str, workload: str = "support"):
        if workload != "support":
            raise HTTPException(409, "Select the support evaluation to compare retry behavior.")
        await handle(workload).execute_update(WorkloadWorkflow.research, viewer)
        return {"requested": True}

    @api.post("/api/sa/{viewer}/draft")
    async def edit(viewer: str, message: Draft, workload: str = "support"):
        view = await read(viewer, workload)
        if viewer != view["current_sa"]:
            raise HTTPException(403, "Only the covering SA can edit this draft.")
        try:
            draft = await asyncio.to_thread(
                records.draft, view, viewer, message.body, message.recipient, message.attachments
            )
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        await handle(workload).execute_update(WorkloadWorkflow.edit, args=[viewer, message.digest, draft])
        return {"status": "pending"}

    @api.post("/api/sa/{viewer}/review")
    async def review(viewer: str, decision: Review, workload: str = "support"):
        status = await handle(workload).execute_update(
            WorkloadWorkflow.review, args=[viewer, decision.digest, decision.approve]
        )
        return {"status": status}

    @api.get("/api/sa/{viewer}/files/{name}")
    async def file(viewer: str, name: str, workload: str = "support"):
        view = await read(viewer, workload)
        try:
            content = await asyncio.to_thread(records.file, view, viewer, name)
        except FileNotFoundError as error:
            raise HTTPException(404, "File unavailable.") from error
        return PlainTextResponse(content, headers={"Cache-Control": "no-store"})

    @api.get("/api/sa/{viewer}/package.zip")
    async def package(viewer: str, workload: str = "support"):
        return await asyncio.to_thread(_package, records, await read(viewer, workload), viewer)

    @api.get("/api/sa/{viewer}/prototypes/{ref}")
    async def prototype(viewer: str, ref: str, workload: str = "support"):
        view = await read(viewer, workload)
        if ref not in view["answers"]:
            raise HTTPException(404, "This draft is unavailable.")
        answer = await asyncio.to_thread(records.read, ref)
        if not answer.get("prototype"):
            raise HTTPException(404, "This draft is unavailable.")
        return PlainTextResponse(
            "# Untested proof of concept for SA review\n\n" + answer["reply"],
            headers={"Content-Disposition": 'attachment; filename="proof-of-concept.md"', "Cache-Control": "no-store"},
        )
