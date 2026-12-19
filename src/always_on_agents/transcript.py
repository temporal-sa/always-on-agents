"""Application archive of completed turns and local email receipts.

Temporal owns the queue, goals and review decisions. The browser combines a
Workflow snapshot with this longer transcript. Slack pages through completed
turns with its own cursor, independent of the browser's recent window.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from .agent.agenda import agenda, evidence
from .agent.assistant_state import task_key
from .agent.sample_data import CONNECTED_APPS, DOCUMENTS, SAMPLE_EVENTS

if TYPE_CHECKING:
    from .store import AppStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS assistant_transcript (
    owner TEXT NOT NULL, seq INTEGER NOT NULL, id TEXT NOT NULL,
    source TEXT NOT NULL, sender TEXT NOT NULL, text TEXT NOT NULL,
    created_at TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('done', 'failed')),
    reply TEXT NOT NULL, attention TEXT NOT NULL, card TEXT,
    PRIMARY KEY(owner, id), UNIQUE(owner, seq)
);
"""

PAGE_SIZE = 100
QUEUED = {"status": "queued", "reply": "", "card": None, "attention": "quiet"}


def research_workflow_id(task_id: str) -> str:
    return f"assistant-research-{task_id}"


def record(store: AppStore, user: str, event: dict | None, changes: dict[str, dict]) -> None:
    """Commit an optional completed turn and the Workflow's updates to earlier cards."""
    with store._tx() as db:
        if event is not None:
            # A retry after a lost acknowledgement must never reopen a resolved card.
            inserted = db.execute(
                """INSERT INTO assistant_transcript
                (owner, seq, id, source, sender, text, created_at, status, reply, attention, card)
                VALUES (:owner, :seq, :id, :source, :sender, :text, :created_at, :status, :reply, :attention, :card)
                ON CONFLICT(owner, id) DO NOTHING""",
                dict(event, owner=user, card=json.dumps(event["card"]) if event.get("card") else None),
            )
            if not inserted.rowcount:
                prior = db.execute(
                    "SELECT seq,source,sender,text FROM assistant_transcript WHERE owner=? AND id=?",
                    (user, event["id"]),
                ).fetchone()
                if any(prior[field] != event[field] for field in prior.keys()):
                    raise ValueError("That event ID already belongs to different content.")
        for key, card in changes.items():
            _record_decision(db, user, key, card)


def _record_decision(db, user: str, key: str, card: dict) -> None:
    """Store the authorized result and its local effect in the same transaction."""
    row = db.execute("SELECT card FROM assistant_transcript WHERE owner=? AND id=?", (user, key)).fetchone()
    if not row or not row["card"]:
        raise ValueError("Missing proposal in transcript.")
    original = json.loads(row["card"])
    replaces = card.get("replaces")
    if replaces:
        card = card["card"]
    if original == card:
        return
    if replaces:
        if (
            original["status"] != "pending"
            or original["digest"] != replaces
            or card["status"] != "pending"
            or original["kind"] != "send"
            or card["kind"] != "send"
        ):
            raise ValueError("This edit conflicts with the recorded proposal.")
    elif original["status"] != "pending" or original != dict(card, status="pending"):
        raise ValueError("This decision conflicts with the recorded proposal.")
    if card["status"] == "sent":
        # The sample provider shares this database. A remote provider must
        # deduplicate by the same message ID or reconcile an uncertain send.
        db.execute(
            "INSERT INTO outbox (message_id,user_id,channel,body,created_at) VALUES (?,?,?,?,?)",
            (
                "assistant:" + task_key(user, key),
                user,
                "email:" + card["recipient"],
                card["body"],
                datetime.now(UTC).isoformat(),
            ),
        )
    db.execute("UPDATE assistant_transcript SET card=? WHERE owner=? AND id=?", (json.dumps(card), user, key))


def last_seq(store: AppStore, user: str) -> int:
    with store._conn() as db:
        return db.execute("SELECT COALESCE(MAX(seq), 0) FROM assistant_transcript WHERE owner=?", (user,)).fetchone()[0]


def lookup(store: AppStore, user: str, key: str) -> dict | None:
    """Read the archived result without presentation changes, even after a rollover."""
    with store._conn() as db:
        row = db.execute("SELECT * FROM assistant_transcript WHERE owner=? AND id=?", (user, key)).fetchone()
        return _event(row) if row else None


def _event(row, now: datetime | None = None) -> dict:
    item = dict(row)
    item.pop("owner", None)
    if item["card"]:
        card = item["card"] = json.loads(item["card"])
        if now and card["status"] == "pending" and card["expires_at"] <= now.isoformat():
            card["status"] = "expired"
    return item


def events_after(store: AppStore, user: str, position: int) -> list[dict]:
    with store._conn() as db:
        now = datetime.now(UTC)
        rows = db.execute(
            "SELECT * FROM assistant_transcript WHERE owner=? AND seq>? ORDER BY seq LIMIT ?",
            (user, position, PAGE_SIZE),
        )
        return [_event(row, now) for row in rows]


def _timeline(db, user: str, queued: list[dict], pending_ids: list[str]) -> list[dict]:
    now = datetime.now(UTC)
    # Show a result only after it commits, even if the Workflow has already decided it.
    items = {event["id"]: event | QUEUED for event in queued}
    # An old delivery can be repeated after its receipt has left the latest page.
    rows = db.execute(
        """WITH recent AS (
            SELECT * FROM assistant_transcript WHERE owner=? ORDER BY seq DESC LIMIT ?
        )
        SELECT * FROM recent
        UNION ALL
        SELECT * FROM assistant_transcript WHERE owner=? AND id IN (SELECT value FROM json_each(?))""",
        (user, PAGE_SIZE, user, json.dumps([*pending_ids, *items])),
    )
    items.update((row["id"], _event(row, now)) for row in rows)
    timeline = sorted(items.values(), key=lambda item: item["seq"])
    # A noisy channel must not hide an unanswered approval.
    pending = [item for item in timeline[:-PAGE_SIZE] if (item["card"] or {}).get("status") == "pending"]
    return pending + timeline[-PAGE_SIZE:]


def _attach_routes(db, user, timeline):
    """Read the routes used at the time, even if today's configuration has changed."""
    calls = {}
    for item in timeline:
        if item["status"] == "done":
            calls[task_key(user, item["id"])] = (item, "")
        # A helper can finish before the assistant has processed its answer.
        if item["source"] == "research":
            task = item["id"].removeprefix("research:")
            item["research_workflow_id"] = research_workflow_id(task)
            for step, label in (("draft", "Draft"), ("verify", "Verification")):
                calls[f"research-{task}/{step}"] = (item, label)
    if not calls:
        return
    # Keep successful responses separate from attempts, including older calls
    # without attribution. Resolve in call order so Draft precedes Verification.
    rows = db.execute(
        """SELECT key,attempt,detail FROM ops WHERE op='model_response'
        AND key IN (SELECT value FROM json_each(?)) ORDER BY id""",
        (json.dumps(list(calls)),),
    )
    latest = {row["key"]: row for row in rows}
    for key, (item, step) in calls.items():
        if key not in latest:
            continue
        row = latest[key]
        route = json.loads(row["detail"])
        if route.get("purpose") != ("research" if step else "personal"):
            continue
        route["attempt"] = row["attempt"]
        if step:
            item.setdefault("research_routes", []).append({"step": step, **route})
        else:
            item["model_route"] = route


def _organizer(store, user, profile, db, now, before=None):
    from .google_sync import read_snapshot

    rows = db.execute(
        """SELECT id,source,sender,text,created_at FROM assistant_transcript
        WHERE owner=? AND source IN ('mail','calendar') AND (? IS NULL OR seq < ?)
        ORDER BY seq DESC LIMIT 100""",
        (user, before, before),
    )
    return agenda(profile, now, read_snapshot(store.data_dir, user), [dict(row) for row in rows])


def view(
    store: AppStore,
    user: str,
    profile: dict,
    queued: list[dict],
    *,
    pending_ids: list[str] | None = None,
    interruptible_id: str = "",
) -> dict:
    with store._conn() as db:
        day = _organizer(store, user, profile, db, datetime.now(UTC))
        timeline = _timeline(db, user, queued, pending_ids or [])
        _attach_routes(db, user, timeline)
        deliveries = [
            dict(row)
            for row in db.execute(
                "SELECT * FROM outbox WHERE user_id=? AND message_id LIKE 'assistant:%' ORDER BY created_at DESC LIMIT 20",
                (user,),
            )
        ]
    return dict(
        profile,
        user_id=user,
        workflow_id="assistant-" + user,
        interruptible_id=interruptible_id,
        timeline=timeline,
        samples=SAMPLE_EVENTS,
        organizer=day,
        connected_apps=CONNECTED_APPS if profile["enabled"] and not day["synced_at"] else [],
        deliveries=deliveries,
    )


def _for_model(event: dict) -> dict:
    """The approval digest stays with the browser and the Workflow."""
    if card := event.get("card"):
        return dict(event, card={k: card[k] for k in ("kind", "recipient", "status", "mode", "body")})
    return event


def context_for(store: AppStore, user: str, event: dict, profile: dict, *, skip_recorded: bool = False) -> dict | None:
    """Skip old deliveries on demand. Delayed research can still read the original turn."""
    now = datetime.now(UTC)
    with store._conn() as db:
        if (
            skip_recorded
            and db.execute("SELECT 1 FROM assistant_transcript WHERE owner=? AND id=?", (user, event["id"])).fetchone()
        ):
            return None
        rows = db.execute(
            """SELECT source,sender,text,reply,created_at,card FROM assistant_transcript
            WHERE owner=? AND seq<? AND status='done' ORDER BY seq DESC LIMIT 14""",
            (user, event["seq"]),
        )
        prior = []
        for row in rows:
            entry = _for_model(_event(row, now))
            prior.append({**entry, "text": row["text"][:1200], "reply": row["reply"][:1400]})
        day = _organizer(store, user, profile, db, now, before=event["seq"])
    samples = profile["enabled"] and not day["synced_at"]
    context = {
        "user_id": user,
        "turn_id": task_key(user, event["id"]),
        "now": now.astimezone(ZoneInfo(profile["timezone"])).isoformat(),
        "event": _for_model(QUEUED | event),
        "recent": prior[::-1],
        "goals": profile.get("goals", []),
        "rules": profile.get("rules", []),
        "preferences": profile.get("preferences", []),
        "organizer": evidence(day, event),
        "connected_apps": CONNECTED_APPS if samples else [],
        "documents": DOCUMENTS if samples else [],
    }
    if event["source"] == "prep":
        key = event["source_id"]
        context["goals"] = [g for g in context["goals"] if g.get("source_id") == key]
        context["recent"] = []
        context["documents"] = []
        context["connected_apps"] = CONNECTED_APPS[2:] if samples and key.startswith("sample:vendor") else []
    return context
