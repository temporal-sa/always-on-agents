"""Application state for the personal assistant, using the sample's SQLite store.

Only inbox IDs cross the scheduling boundary. Sending to the local provider
and recording its receipt share one transaction. A remote destination would
need to recognize the same message key or support reconciliation.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .agent.sample_data import CONNECTED_APPS, DOCUMENTS, SAMPLE_EVENTS

if TYPE_CHECKING:
    from .store import AppStore

MAX_ACTIVE_GOALS = 16
INACTIVE_GOALS_TO_KEEP = 12

SCHEMA = """
CREATE TABLE IF NOT EXISTS assistant_profiles (owner TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS assistant_events (
    seq INTEGER PRIMARY KEY, owner TEXT NOT NULL, id TEXT NOT NULL, source TEXT NOT NULL,
    sender TEXT NOT NULL, text TEXT NOT NULL, created_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued', reply TEXT NOT NULL DEFAULT '',
    attention TEXT NOT NULL DEFAULT 'quiet', card TEXT, UNIQUE(owner, id)
);
CREATE INDEX IF NOT EXISTS assistant_pending ON assistant_events(owner,status,seq);
CREATE INDEX IF NOT EXISTS assistant_history ON assistant_events(owner,seq);
"""


def _profile(db, user: str) -> dict:
    row = db.execute("SELECT data FROM assistant_profiles WHERE owner=?", (user,)).fetchone()
    return (
        json.loads(row[0])
        if row
        else {
            "enabled": False,
            "timezone": "UTC",
            "morning_at": "08:00",
            "next_morning": "",
            "goals": [],
            "rules": [],
            "preferences": [],
            "revision": 0,
        }
    )


def _save(db, user, profile):
    db.execute("INSERT OR REPLACE INTO assistant_profiles VALUES (?,?)", (user, json.dumps(profile)))


def _next_morning(now: datetime, profile: dict) -> str:
    local = now.astimezone(ZoneInfo(profile["timezone"]))
    hour, minute = map(int, profile["morning_at"].split(":"))
    # Use the first occurrence of a repeated wall time when daylight saving ends.
    due = local.replace(hour=hour, minute=minute, second=0, microsecond=0, fold=0)
    if due.astimezone(UTC) <= now.astimezone(UTC):
        due += timedelta(days=1)
    return due.astimezone(UTC).isoformat()


def _insert(db, user, key, source, sender, text, now) -> bool:
    cur = db.execute(
        """INSERT OR IGNORE INTO assistant_events
        (owner,id,source,sender,text,created_at) VALUES (?,?,?,?,?,?)""",
        (user, key, source, sender, text, now.isoformat()),
    )
    if cur.rowcount:
        return True
    prior = db.execute("SELECT source,sender,text FROM assistant_events WHERE owner=? AND id=?", (user, key)).fetchone()
    if tuple(prior) != (source, sender, text):
        raise ValueError("That event ID already belongs to different content.")
    return False


def receive(store: AppStore, user, key, source, sender, text) -> bool:
    with store._tx() as db:
        return _insert(db, user, key, source, sender, text, datetime.now(UTC))


def configure(store: AppStore, user: str, enabled: bool, timezone: str, morning_at: str) -> None:
    try:
        ZoneInfo(timezone)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError("Choose an IANA time zone such as America/Los_Angeles.") from exc
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", morning_at):
        raise ValueError("Choose a local time in HH:MM format.")
    now = datetime.now(UTC)
    with store._tx() as db:
        profile = _profile(db, user)
        if (profile["enabled"], profile["timezone"], profile["morning_at"]) == (enabled, timezone, morning_at):
            return
        starting = enabled and not profile["enabled"]
        profile.update(enabled=enabled, timezone=timezone, morning_at=morning_at, revision=profile["revision"] + 1)
        profile["next_morning"] = _next_morning(now, profile) if enabled else ""
        _save(db, user, profile)
        if starting:
            _insert(
                db,
                user,
                f"start:{profile['revision']}",
                "start",
                "Connected apps",
                "Review the sample inbox, calendar and team chat. Prepare a first brief.",
                now,
            )


def pause_goal(store, user, goal_id):
    with store._tx() as db:
        profile = _profile(db, user)
        goal = next((g for g in profile["goals"] if g["id"] == goal_id), None)
        if not goal:
            raise ValueError("Goal not found.")
        goal.update(status="paused", wake_at="")
        _save(db, user, profile)


def _pending(db, user):
    return db.execute(
        "SELECT * FROM assistant_events WHERE owner=? AND status='queued' ORDER BY seq LIMIT 1", (user,)
    ).fetchone()


def next_event(store: AppStore, user: str, now: datetime) -> dict:
    """Reread the routine when the timer fires. Edits can make a wake-up obsolete."""
    with store._tx() as db:
        # An earlier owner message may pause or change a goal. Process it before
        # committing the next occurrence, then reread the current definition.
        if event := _pending(db, user):
            return {"id": event["id"], "source": event["source"]}
        profile = _profile(db, user)
        if profile["enabled"] and profile["next_morning"] <= now.isoformat():
            key = f"morning:{profile['revision']}:{profile['next_morning']}"
            _insert(
                db, user, key, "morning", "Daily brief", "What matters today? Include changes and open decisions.", now
            )
            profile["next_morning"] = _next_morning(now, profile)
            _save(db, user, profile)
            return {"id": key, "source": "morning"}
        for goal in profile["goals"]:
            if goal["wake_at"] and goal["wake_at"] <= now.isoformat():
                key = f"follow:{goal['id']}:{goal['wake_at']}"
                _insert(db, user, key, "follow_up", "Goal check", goal["title"] + " — " + goal["next_step"], now)
                goal["wake_at"] = ""
                _save(db, user, profile)
                return {"id": key, "source": "follow_up"}
        waits = [profile["next_morning"], *(goal["wake_at"] for goal in profile["goals"])]
        return {"due": min(filter(None, waits), default="")}


def _event(row, now):
    item = dict(row)
    item.pop("owner", None)
    if item["card"]:
        card = item["card"] = json.loads(item["card"])
        if card["status"] == "pending" and card["expires_at"] <= now.isoformat():
            card["status"] = "expired"
    return item


def _history(db, user, now, limit=100):
    # A busy channel must not push an unanswered approval off the screen.
    rows = db.execute(
        """SELECT * FROM assistant_events WHERE owner=? AND
        (seq IN (SELECT seq FROM assistant_events WHERE owner=? ORDER BY seq DESC LIMIT ?)
         OR (card IS NOT NULL AND json_extract(card,'$.status')='pending'
             AND json_extract(card,'$.expires_at')>?)) ORDER BY seq DESC""",
        (user, user, limit, now.isoformat()),
    )
    return [_event(row, now) for row in rows][::-1]


def events_after(store, user, position):
    """Connectors page forward from a receipt, independently of the browser's recent window."""
    with store._conn() as db:
        now = datetime.now(UTC)
        rows = db.execute(
            "SELECT * FROM assistant_events WHERE owner=? AND seq>? ORDER BY seq LIMIT 100", (user, position)
        )
        return [_event(row, now) for row in rows]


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


def view(store, user):
    with store._conn() as db:
        profile = _profile(db, user)
        timeline = _history(db, user, datetime.now(UTC))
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
        timeline=timeline,
        samples=SAMPLE_EVENTS,
        connected_apps=CONNECTED_APPS if profile["enabled"] else [],
        deliveries=deliveries,
    )


def context_for(store, user, key):
    with store._conn() as db:
        now = datetime.now(UTC)
        profile = _profile(db, user)
        current = db.execute("SELECT * FROM assistant_events WHERE owner=? AND id=?", (user, key)).fetchone()
        history = db.execute(
            """SELECT source,sender,text,reply,created_at,card FROM assistant_events
            WHERE owner=? AND seq<? AND status='done' ORDER BY seq DESC LIMIT 14""",
            (user, current["seq"]),
        )
        prior = []
        for row in history:
            entry = _event(row, now)
            if entry["card"]:
                entry["card"] = {k: entry["card"][k] for k in ("kind", "recipient", "status", "mode", "body")}
            prior.append({**entry, "text": row["text"][:1200], "reply": row["reply"][:1400]})
        prior.reverse()
    return {
        "user_id": user,
        "turn_id": task_key(user, key),
        "now": now.astimezone(ZoneInfo(profile["timezone"])).isoformat(),
        "event": _event(current, now),
        "recent": prior,
        "goals": profile["goals"],
        "rules": profile["rules"],
        "preferences": profile["preferences"],
        "connected_apps": CONNECTED_APPS if profile["enabled"] else [],
        "documents": DOCUMENTS if profile["enabled"] else [],
    }


def research_workflow_id(task_id: str) -> str:
    return f"assistant-research-{task_id}"


def task_key(user: str, key: str) -> str:
    return hashlib.sha256(json.dumps([user, key]).encode()).hexdigest()


def _apply_goal(profile, event, plan, now):
    action = plan["goal_action"]
    if not action:
        return
    owner = event["source"] == "user"
    # An untrusted event can suggest work. Only the owner may change the agenda.
    if not owner and not (
        event["source"] == "follow_up"
        and action == "update"
        and event["id"].startswith("follow:" + plan["goal_id"] + ":")
    ):
        return
    goals = profile["goals"]
    at_capacity = sum(g["status"] == "active" for g in goals) >= MAX_ACTIVE_GOALS
    if action == "create":
        if at_capacity:
            raise ValueError("Pause an active goal before adding another.")
        goal = {"id": str(event["seq"]), "title": plan["goal_title"], "status": "active"}
        goals.insert(0, goal)
        active = [g for g in goals if g["status"] == "active"]
        inactive = [g for g in goals if g["status"] != "active"]
        profile["goals"] = active + inactive[:INACTIVE_GOALS_TO_KEEP]
    else:
        goal = next((g for g in goals if g["id"] == plan["goal_id"]), None)
        if not goal:
            raise ValueError("I can’t find that goal. Check Goals for its current name.")
        if not owner and goal["status"] != "active":
            return
        if action == "update" and goal["status"] != "active" and at_capacity:
            raise ValueError("Pause an active goal before resuming another.")
        goal["status"] = {"update": "active", "pause": "paused", "done": "done"}[action]
    goal["next_step"] = plan["next_step"] or goal.get("next_step", "")
    goal["wake_at"] = (
        (now + timedelta(minutes=plan["minutes"])).isoformat() if goal["status"] == "active" and plan["minutes"] else ""
    )


def _mode(profile, recipient):
    return next((r["mode"] for r in profile["rules"] if r["recipient"] == recipient), "ask")


def _send(db, user, key, card, now):
    # The destination in this example is a local ledger, never an email API.
    db.execute(
        "INSERT INTO outbox (message_id,user_id,channel,body,created_at) VALUES (?,?,?,?,?)",
        ("assistant:" + task_key(user, key), user, "email:" + card["recipient"], card["body"], now.isoformat()),
    )
    card["status"] = "sent"


def _direct_send(text: str, recipient: str) -> bool:
    """Only an unambiguous send request may bypass the one-time review."""
    pattern = r"(?:please )?send (?:(?:a|an|the|this) (?:note|draft|message|email) )?to "
    return bool(re.fullmatch(pattern + re.escape(recipient) + r"[.!]?", text.strip().lower()))


def _proposal(user, profile, event, plan, now):
    action = plan["action"]
    if action == "none":
        return None
    recipient = plan["recipient"]
    owner = event["source"] == "user"
    rule = action == "rule"
    if rule and not owner:
        return None
    card = {
        "kind": "rule" if rule else "send",
        "recipient": recipient,
        "status": "pending",
        "body": "" if rule else plan["body"],
        "mode": plan["mode"] if rule else "",
        "expires_at": (now + timedelta(hours=24)).isoformat(),
    }
    card["digest"] = task_key(user, json.dumps([event["id"], card], sort_keys=True))
    if not rule and _mode(profile, recipient) == "block":
        card["status"] = "blocked"
    return card


def _send_saved_draft(db, user, profile, recipient, now):
    """A reference to a draft always means the saved bytes, never a fresh model completion."""
    rows = db.execute(
        """SELECT id,source,card FROM assistant_events WHERE owner=?
        AND json_extract(card,'$.kind')='send' AND json_extract(card,'$.recipient')=?
        AND json_extract(card,'$.status')='pending' AND json_extract(card,'$.expires_at')>? LIMIT 2""",
        (user, recipient, now.isoformat()),
    ).fetchall()
    if not rows:
        return f"There’s no pending draft for {recipient}. Ask me to prepare one first."
    if len(rows) != 1 or rows[0]["source"] != "user" or _mode(profile, recipient) != "allow":
        return "Please review the exact email in the conversation and approve the one you want to send."
    row = rows[0]
    draft = json.loads(row["card"])
    _send(db, user, row["id"], draft, now)
    db.execute("UPDATE assistant_events SET card=? WHERE owner=? AND id=?", (json.dumps(draft), user, row["id"]))
    return f"I put the saved draft for {recipient} in the local outbox."


def _obsolete(event, profile):
    # A browser edit can race a model call even though conversation turns run serially.
    if event["source"] in ("start", "morning"):
        return not profile["enabled"] or event["id"].split(":")[1] != str(profile["revision"])
    if event["source"] == "follow_up":
        goal_id = event["id"].split(":")[1]
        return not any(g["id"] == goal_id and g["status"] == "active" for g in profile["goals"])
    return False


def finish(store, user, key, plan, *, failed=False):
    """Commit the result and any local effect once, including after an Activity retry."""
    now = datetime.now(UTC)
    with store._tx() as db:
        event = db.execute("SELECT * FROM assistant_events WHERE owner=? AND id=?", (user, key)).fetchone()
        if event["status"] != "queued":
            return
        profile = _profile(db, user)
        card = None
        if _obsolete(event, profile):
            plan = {"reply": "Skipped because the schedule changed.", "attention": "quiet"}
            failed = False
        elif (
            not failed
            and event["source"] == "user"
            and plan["action"] == "send"
            and _mode(profile, plan["recipient"]) != "block"
            and _direct_send(event["text"], plan["recipient"])
        ):
            plan = {"reply": _send_saved_draft(db, user, profile, plan["recipient"], now), "attention": "notify"}
        elif not failed:
            _apply_goal(profile, event, plan, now)
            if event["source"] == "user" and plan["preference"]:
                profile["preferences"] = [*profile["preferences"], plan["preference"]][-12:]
            card = _proposal(user, profile, event, plan, now)
            _save(db, user, profile)
        attention = "notify" if event["source"] == "user" or card else plan["attention"]
        db.execute(
            "UPDATE assistant_events SET status=?,reply=?,attention=?,card=? WHERE owner=? AND id=?",
            ("failed" if failed else "done", plan["reply"], attention, json.dumps(card) if card else None, user, key),
        )


def _approve_rule(db, user, seq, profile, card):
    recipient = card["recipient"]
    profile["rules"] = [r for r in profile["rules"] if r["recipient"] != recipient]
    profile["rules"].append({"recipient": recipient, "mode": card["mode"]})
    _save(db, user, profile)
    # Older approvals cannot restore superseded permissions. A block also
    # invalidates drafts that arrived while the owner was reviewing the rule.
    db.execute(
        """UPDATE assistant_events SET card=json_set(card,'$.status','superseded')
        WHERE owner=? AND json_extract(card,'$.recipient')=?
        AND json_extract(card,'$.status')='pending'
        AND (seq<? OR (?='block' AND json_extract(card,'$.kind')='send'))""",
        (user, recipient, seq, card["mode"]),
    )
    card["status"] = "approved"


def review(store, user, key, digest, approve):
    """The browser confirms the exact proposal. No model tool can call this path."""
    now = datetime.now(UTC)
    with store._tx() as db:
        row = db.execute("SELECT * FROM assistant_events WHERE owner=? AND id=?", (user, key)).fetchone()
        card = _event(row, now)["card"] if row else None
        if not card or digest != card["digest"]:
            raise ValueError("This proposal does not match the one displayed.")
        if card["status"] != "pending":
            if (approve and card["status"] in {"sent", "approved"}) or (not approve and card["status"] == "denied"):
                return card["status"]
            raise ValueError("This proposal is no longer pending.")
        profile = _profile(db, user)
        recipient = card["recipient"]
        if not approve:
            card["status"] = "denied"
        elif card["kind"] == "rule":
            _approve_rule(db, user, row["seq"], profile, card)
        else:
            if _mode(profile, recipient) == "block":
                raise ValueError("The current permission blocks delivery to this recipient.")
            _send(db, user, key, card, now)
        db.execute("UPDATE assistant_events SET card=? WHERE owner=? AND id=?", (json.dumps(card), user, key))
        return card["status"]
