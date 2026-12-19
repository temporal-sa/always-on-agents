"""The owner's agenda and authority, carried by the conversation Workflow.

The Workflow supplies the time. Decisions change state and return the exact
cards to publish. An Activity records those changes and any local delivery.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .messages import serialized_size

MAX_ACTIVE_GOALS = 16
MAX_PENDING_REVIEWS = 24
MAX_REVIEW_BYTES = 384 * 1024
MAX_RULES = 128


def task_key(user: str, key: str) -> str:
    return hashlib.sha256(json.dumps([user, key]).encode()).hexdigest()


def _profile() -> dict:
    return {
        "enabled": False,
        "timezone": "UTC",
        "morning_at": "08:00",
        "next_morning": "",
        "revision": 0,
        "goals": [],
        "rules": [],
        "preferences": [],
    }


@dataclass
class AssistantState:
    user: str
    profile: dict = field(default_factory=_profile)
    pending: dict[str, dict] = field(default_factory=dict)

    def configure(self, enabled: bool, timezone: str, morning_at: str, next_morning: str) -> dict | None:
        """Editing a routine invalidates an in-flight brief. Only enabling starts one immediately."""
        profile = self.profile
        if (profile["enabled"], profile["timezone"], profile["morning_at"]) == (enabled, timezone, morning_at):
            return None
        starting = enabled and not profile["enabled"]
        profile.update(
            enabled=enabled,
            timezone=timezone,
            morning_at=morning_at,
            next_morning=next_morning if enabled else "",
            revision=profile["revision"] + 1,
        )
        if not starting:
            return None
        return {
            "id": f"start:{profile['revision']}",
            "source": "start",
            "sender": "Connected apps",
            "text": "Review the connected inbox, calendar and team chat. Prepare a first brief.",
        }

    def pause_goal(self, goal_id: str) -> None:
        goal = next((g for g in self.profile["goals"] if g["id"] == goal_id), None)
        if not goal:
            raise ValueError("Goal not found.")
        goal.update(status="paused", wake_at="", version=goal.get("version", 0) + 1)

    def organize(self, change: dict, now: datetime) -> None:
        """Explicit owner edits use the same goals and timer as conversational requests."""
        if change["action"] == "forget":
            self.profile["preferences"] = [p for p in self.profile["preferences"] if p != change["value"]]
            return
        key = change["id"]
        if change["action"] == "mail":
            # Keep local choices separate from the read-only provider snapshot.
            triage = self.profile.setdefault("triage", {})
            if key not in triage and len(triage) >= 500:
                # JSON key order can change across runs. Expire the oldest decision by timestamp.
                oldest = min(triage, key=lambda k: (triage[k]["at"], k))
                del triage[oldest]
            triage[key] = {"archived": change["archived"], "unread": change["unread"], "at": now.isoformat()}
            return
        goals = self.profile["goals"]
        old = next((g for g in goals if g["id"] == key), None)
        if not old and not re.fullmatch(r"[a-f0-9-]{36}", key):
            raise ValueError("This task is no longer available.")
        task = {k: change[k] for k in ("id", "title", "next_step", "status", "wake_at")}
        if source := change.get("source_id") or (old or {}).get("source_id"):
            task["source_id"] = source
        if task["status"] != "active":
            task["wake_at"] = ""
        if old and all(old.get(k) == v for k, v in task.items()):
            return
        if task["wake_at"] and task["wake_at"] <= now.isoformat():
            raise ValueError("Choose a reminder time in the future.")
        if task["status"] == "active" and sum(g["status"] == "active" and g != old for g in goals) >= MAX_ACTIVE_GOALS:
            raise ValueError("Pause an active goal before adding another.")
        task["version"] = (old or {}).get("version", 0) + 1
        others = [g for g in goals if g != old]
        self.profile["goals"] = [
            task,
            *(g for g in others if g["status"] == "active"),
            *[g for g in others if g["status"] != "active"][:12],
        ]

    def due(self) -> str:
        """All deadlines are UTC ISO timestamps. The earliest one drives a single timer."""
        deadlines = [self.profile["next_morning"]]
        deadlines.extend(g["wake_at"] for g in self.profile["goals"])
        deadlines.extend(item["card"]["expires_at"] for item in self.pending.values())
        return min(filter(None, deadlines), default="")

    def take_due(self, now: datetime, next_morning: str = "") -> dict | None:
        """After draining owner messages, turn one current deadline into an event."""
        due = self.profile["next_morning"]
        if due and due <= now.isoformat():
            if not next_morning or next_morning <= now.isoformat():
                raise ValueError("A morning brief needs its next future occurrence.")
            self.profile["next_morning"] = next_morning
            return {
                "id": f"morning:{self.profile['revision']}:{due}",
                "source": "morning",
                "sender": "Daily brief",
                "text": "What matters today? Include changes and open decisions.",
            }
        for goal in self.profile["goals"]:
            due = goal["wake_at"]
            if due and due <= now.isoformat():
                goal["wake_at"] = ""
                return {
                    "id": f"follow:{goal['id']}:{due}",
                    "source": "follow_up",
                    "sender": "Goal check",
                    "text": goal["title"] + (" — " + goal["next_step"] if goal["next_step"] else ""),
                    "version": goal.get("version", 0),
                }
        return None

    def _obsolete(self, event: dict) -> bool:
        # An owner can pause a goal or edit a routine while inference is running.
        if event["source"] in ("start", "morning"):
            return not self.profile["enabled"] or event["id"].split(":")[1] != str(self.profile["revision"])
        if event["source"] == "follow_up":
            goal_id = event["id"].split(":")[1]
            return not any(
                g["id"] == goal_id and g["status"] == "active" and g.get("version", 0) == event.get("version", 0)
                for g in self.profile["goals"]
            )
        return False

    def _apply_goal(self, event: dict, plan: dict, now: datetime) -> None:
        action = plan["goal_action"]
        if not action:
            return
        # The only delegated goal edit is rescheduling this same check-in.
        if event["source"] != "user" and not (
            event["source"] == "follow_up"
            and action == "update"
            and event["id"].startswith("follow:" + plan["goal_id"] + ":")
        ):
            return
        goals = self.profile["goals"]
        active = [g for g in goals if g["status"] == "active"]
        if action == "create":
            if len(active) >= MAX_ACTIVE_GOALS:
                raise ValueError("Pause an active goal before adding another.")
            goal = {"id": str(event["seq"]), "title": plan["goal_title"], "status": "active"}
            inactive = [g for g in goals if g["status"] != "active"]
            self.profile["goals"] = [goal, *active, *inactive[:12]]
        else:
            goal = next((g for g in goals if g["id"] == plan["goal_id"]), None)
            if not goal:
                raise ValueError("I can’t find that goal. Check Goals for its current name.")
            if action == "update" and goal["status"] != "active" and len(active) >= MAX_ACTIVE_GOALS:
                raise ValueError("Pause an active goal before resuming another.")
            goal["status"] = {"update": "active", "pause": "paused", "done": "done"}[action]
        goal["next_step"] = plan["next_step"] or goal.get("next_step", "")
        delay = plan["minutes"] if goal["status"] == "active" else 0
        goal["wake_at"] = (now + timedelta(minutes=delay)).isoformat() if delay else ""

    def _mode(self, recipient: str) -> str:
        return next((r["mode"] for r in self.profile["rules"] if r["recipient"] == recipient), "ask")

    def _proposal(self, event: dict, plan: dict, now: datetime) -> dict | None:
        rule = plan["action"] == "rule"
        if plan["action"] == "none" or (rule and event["source"] != "user"):
            return None
        card = {
            "kind": "rule" if rule else "send",
            "recipient": plan["recipient"],
            "status": "pending",
            "body": "" if rule else plan["body"],
            "mode": plan["mode"] if rule else "",
            "expires_at": (now + timedelta(hours=24)).isoformat(),
        }
        card["digest"] = task_key(self.user, json.dumps([event["id"], card], sort_keys=True))
        if not rule and self._mode(plan["recipient"]) == "block":
            card["status"] = "blocked"
        return card

    def _open_reviews(self, now: datetime) -> dict[str, dict]:
        stamp = now.isoformat()
        return {key: item for key, item in self.pending.items() if item["card"]["expires_at"] > stamp}

    def expire(self, now: datetime) -> None:
        self.pending = self._open_reviews(now)

    def _send_saved_draft(self, pending: dict, recipient: str) -> tuple[str, dict]:
        """A direct send can only authorize one unambiguous, owner-requested draft."""
        drafts = [
            key
            for key, item in pending.items()
            if item["card"]["kind"] == "send" and item["card"]["recipient"] == recipient
        ]
        if not drafts:
            return f"There’s no pending draft for {recipient}. Ask me to prepare one first.", {}
        if len(drafts) != 1 or pending[drafts[0]]["source"] != "user" or self._mode(recipient) != "allow":
            return "Please review the exact email in the conversation and approve the one you want to send.", {}
        key = drafts[0]
        saved = pending.pop(key)["card"]
        return f"I put the saved draft for {recipient} in the local outbox.", {key: saved | {"status": "sent"}}

    def finish(self, event: dict, plan: dict, now: datetime, *, failed: bool = False) -> dict[str, dict]:
        """Apply a validated turn to its event. Return changes to earlier cards."""
        pending = self._open_reviews(now)
        changes = {}
        card = None
        reply, attention = plan["reply"], plan["attention"]
        if self._obsolete(event):
            reply, attention, failed = "Skipped because the schedule changed.", "quiet", False
        elif not failed:
            if (
                event["source"] == "user"
                and plan["action"] == "send"
                and self._mode(plan["recipient"]) != "block"
                and _direct_send(event["text"], plan["recipient"])
            ):
                reply, changes = self._send_saved_draft(pending, plan["recipient"])
            else:
                card = self._proposal(event, plan, now)
                if card and card["status"] == "pending":
                    pending[event["id"]] = {"seq": event["seq"], "source": event["source"], "card": card.copy()}
                    if len(pending) > MAX_PENDING_REVIEWS or serialized_size(pending) > MAX_REVIEW_BYTES:
                        raise ValueError("Resolve an outstanding review before adding another.")
                self._apply_goal(event, plan, now)
                if event["source"] == "user" and plan["preference"]:
                    self.profile["preferences"] = [*self.profile["preferences"], plan["preference"]][-12:]
        self.pending = pending
        if event["source"] in ("user", "prep") or card or (event.get("version") and not self._obsolete(event)):
            attention = "notify"
        event.update(status="failed" if failed else "done", reply=reply, attention=attention, card=card)
        return changes

    def edit_draft(self, key: str, digest: str, recipient: str, body: str, now: datetime) -> dict:
        """Bind a fresh approval to this exact revision, even when undoing an edit."""
        pending = self._open_reviews(now)
        item = pending.get(key)
        if not item or item["card"]["kind"] != "send":
            raise ValueError("This draft is no longer pending.")
        original = item["card"]
        if original["digest"] != digest:
            raise ValueError("The draft has changed. Review the current version.")
        if self._mode(recipient) == "block":
            raise ValueError("Email to this recipient is blocked.")
        card = dict(original, recipient=recipient, body=body)
        card["digest"] = task_key(self.user, json.dumps(card, sort_keys=True))
        pending[key] = dict(item, card=card, source="compose")
        if serialized_size(pending) > MAX_REVIEW_BYTES:
            raise ValueError("Resolve an outstanding review before expanding this draft.")
        self.pending = pending
        return {key: {"replaces": digest, "card": card}}

    def review(self, key: str, digest: str, approve: bool, now: datetime) -> dict[str, dict]:
        """Confirm the displayed proposal under the rules in force at decision time."""
        pending = self._open_reviews(now)
        item = pending.pop(key, None)
        if item is None:
            raise ValueError("This proposal is no longer pending.")
        card = item["card"]
        if card["digest"] != digest:
            raise ValueError("This proposal does not match the one displayed.")
        recipient = card["recipient"]
        changes = {}
        if not approve:
            status = "denied"
        elif card["kind"] == "send":
            if self._mode(recipient) == "block":
                raise ValueError("The current permission blocks delivery to this recipient.")
            status = "sent"
        else:
            rules = [r for r in self.profile["rules"] if r["recipient"] != recipient]
            if len(rules) >= MAX_RULES:
                raise ValueError("The assistant has reached its standing permission limit.")
            self.profile["rules"] = [*rules, {"recipient": recipient, "mode": card["mode"]}]
            status = "approved"
            # An older button cannot reverse this rule. A block also closes newer drafts.
            for other_key, other in list(pending.items()):
                proposal = other["card"]
                blocked = card["mode"] == "block" and proposal["kind"] == "send"
                if proposal["recipient"] == recipient and (other["seq"] < item["seq"] or blocked):
                    changes[other_key] = proposal | {"status": "superseded"}
                    del pending[other_key]
        self.pending = pending
        changes[key] = card | {"status": status}
        return changes


def _direct_send(text: str, recipient: str) -> bool:
    pattern = r"(?:please )?send (?:(?:a|an|the|this) (?:note|draft|message|email) )?to "
    return bool(re.fullmatch(pattern + re.escape(recipient) + r"[.!]?", text.strip().lower()))


# agent(invariant): ZoneInfo reads host time-zone data. Call these helpers only
# from a client or Activity. The Workflow receives the recorded UTC deadline.
def validate_schedule(timezone: str, morning_at: str) -> None:
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", morning_at):
        raise ValueError("Choose a local time in HH:MM format.")
    try:
        ZoneInfo(timezone)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError("Choose an IANA time zone such as America/Los_Angeles.") from exc


def next_morning(now: datetime, timezone: str, morning_at: str) -> str:
    local = now.astimezone(ZoneInfo(timezone))
    hour, minute = map(int, morning_at.split(":"))
    # Choose the first occurrence when clocks go back.
    due = local.replace(hour=hour, minute=minute, second=0, microsecond=0, fold=0)
    if due.astimezone(UTC) <= now.astimezone(UTC):
        due += timedelta(days=1)
    return due.astimezone(UTC).isoformat()
