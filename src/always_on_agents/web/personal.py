"""Local API for the primary conversation. The demo user selector is not authentication."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Literal

from fastapi import HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field, StrictBool

from .. import inbox
from ..assistant import assistant_view, submit_event, wake


class Event(BaseModel):
    event_id: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,120}$")
    source: Literal["user", "mail", "calendar", "chat"]
    sender: str = Field(min_length=1, max_length=120)
    text: str = Field(min_length=1, max_length=4000)


class Setup(BaseModel):
    enabled: StrictBool
    timezone: str
    morning_at: str


class Review(BaseModel):
    event_id: str
    digest: str
    approve: StrictBool


def register(api, client, settings, store, check_id):
    @api.get("/guide/slack", response_class=PlainTextResponse)
    def slack_guide():
        path = Path(__file__).resolve().parents[3] / "docs" / "slack.md"
        if path.is_file():
            return path.read_text()
        return "See docs/slack.md in the always-on-agents checkout for setup and scopes."

    @api.get("/api/assistant/{user}")
    def home(user: str):
        return assistant_view(settings, check_id(user))

    @api.post("/api/assistant/{user}/events")
    async def accept(user: str, event: Event):
        try:
            inserted = await submit_event(client(), settings, check_id(user), **event.model_dump())
        except ValueError as err:
            raise HTTPException(409, str(err)) from err
        return {"inserted": inserted}

    @api.post("/api/assistant/{user}/setup")
    async def setup(user: str, request: Setup):
        try:
            await asyncio.to_thread(inbox.configure, store, check_id(user), **request.model_dump())
        except ValueError as err:
            raise HTTPException(400, str(err)) from err
        await wake(client(), settings, user)
        return {"enabled": request.enabled}

    @api.post("/api/assistant/{user}/review")
    def decide(user: str, request: Review):
        try:
            status = inbox.review(store, check_id(user), request.event_id, request.digest, request.approve)
        except ValueError as err:
            raise HTTPException(409, str(err)) from err
        return {"status": status}

    @api.post("/api/assistant/{user}/goals/{goal_id}/pause")
    async def pause(user: str, goal_id: str):
        try:
            await asyncio.to_thread(inbox.pause_goal, store, check_id(user), goal_id)
        except ValueError as err:
            raise HTTPException(404, str(err)) from err
        await wake(client(), settings, user)
        return {"status": "paused"}
