"""Local API for the primary conversation. The demo user selector is not authentication."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Literal

from fastapi import HTTPException, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field, StrictBool

from .. import assistant


class Event(BaseModel):
    event_id: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,120}$")
    source: Literal["user", "mail", "calendar", "chat"]
    sender: str = Field(min_length=1, max_length=120)
    text: str = Field(min_length=1, max_length=4000)


class Setup(BaseModel):
    enabled: StrictBool
    timezone: str
    morning_at: str


class Interrupt(BaseModel):
    event_id: str = Field(pattern=r"^[A-Za-z0-9_.:-]{1,160}$")


class Review(BaseModel):
    event_id: str
    digest: str
    approve: StrictBool


@contextmanager
def _workflow_errors(invalid=409):
    try:
        yield
    except ValueError as err:
        raise HTTPException(invalid, str(err)) from err
    except TimeoutError as err:
        detail = str(err) or "Waiting for the assistant worker. Retry when it is running."
        raise HTTPException(503, detail) from err


def register_personal_routes(api, client, settings, store, check_id):
    @api.get("/guide/slack", response_class=PlainTextResponse)
    def slack_guide():
        path = Path(__file__).resolve().parents[3] / "docs" / "slack.md"
        if path.is_file():
            return path.read_text()
        return "See docs/slack.md in the always-on-agents checkout for setup and scopes."

    @api.get("/api/assistant/{user}")
    async def home(user: str):
        with _workflow_errors():
            return await assistant.assistant_view(client(), settings, check_id(user), store=store)

    @api.post("/api/assistant/{user}/events")
    async def accept(user: str, event: Event, response: Response):
        with _workflow_errors():
            inserted = await assistant.submit_event(client(), settings, check_id(user), **event.model_dump())
        if inserted is None:
            # Temporal received the message. A worker will check its ID when it resumes.
            response.status_code = 202
        return {"inserted": inserted}

    @api.post("/api/assistant/{user}/interrupt")
    async def interrupt(user: str, request: Interrupt):
        with _workflow_errors():
            stopping = await assistant.interrupt(client(), settings, check_id(user), request.event_id)
        return {"stopping": stopping}

    @api.post("/api/assistant/{user}/setup")
    async def setup(user: str, request: Setup):
        with _workflow_errors(invalid=400):
            await assistant.configure(client(), settings, check_id(user), **request.model_dump())
        return {"enabled": request.enabled}

    @api.post("/api/assistant/{user}/review")
    async def decide(user: str, request: Review):
        with _workflow_errors():
            status = await assistant.review(client(), settings, check_id(user), **request.model_dump())
        return {"status": status}

    @api.post("/api/assistant/{user}/goals/{goal_id}/pause")
    async def pause(user: str, goal_id: str):
        with _workflow_errors(invalid=404):
            await assistant.pause_goal(client(), settings, check_id(user), goal_id)
        return {"status": "paused"}
