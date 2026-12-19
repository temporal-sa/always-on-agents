"""One signed customer workload. The Workflow supplies time and normalized evidence.

A source adapter resolves identities and stable action IDs before intake. Raw
transcripts and files stay with the source. Rebuild delivery decisions after
each change, including changes that arrived while workers were offline.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from ..agent.assistant_state import task_key

SA_ROLES = {"assigned_sa", "covering_sa"}
INTERNAL_ROLES = SA_ROLES | {"technical_owner", "account_executive"}
RULES = ("task_reminder", "ae_request")
ACCOUNT_CHANGES = {"coverage", "access", "person", "account", "milestone", "calendar"}


def _time(value: str | None) -> datetime | None:
    """A deadline without an offset is ambiguous. Never infer the worker's timezone."""
    try:
        result = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return result if result.tzinfo else None


def _stale(stamp: str | None, watermark: str | None) -> bool:
    """Different source IDs have independent revisions. Compare their effective times."""
    previous = _time(watermark)
    if not previous:
        return False
    current = _time(stamp)
    return not current or current < previous


@dataclass
class Workload:
    account: dict
    workload_id: str
    people: list[dict]
    readers: list[str]
    revisions: dict[str, int] = field(default_factory=dict)
    updated_at: dict[str, str] = field(default_factory=dict)
    actions: dict[str, dict] = field(default_factory=dict)
    unmatched: dict[str, dict] = field(default_factory=dict)
    questions: dict[str, dict] = field(default_factory=dict)
    proposals: dict[str, dict] = field(default_factory=dict)
    rules: dict[str, dict] = field(default_factory=dict)
    covering_sa: str = ""
    coverage_until: str = ""
    meeting_at: str = ""
    meeting_source: str = ""
    alerts: dict[str, dict] = field(default_factory=dict)
    requests: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.account.get("signed") is not True or not self.account.get("id"):
            raise ValueError("Confirm the signed account in Salesforce.")
        if sum(w["id"] == self.workload_id for w in self.account["workloads"]) != 1:
            raise ValueError("Select one workload on this account.")

    def _person(self, who: str) -> dict | None:
        people = [person for person in self.people if person.get("id") == who]
        return people[0] if who and len(people) == 1 else None

    def _role(self, who: str) -> str:
        person = self._person(who)
        return person.get("role", "") if person and person.get("internal") is True else ""

    def can_read(self, viewer: str) -> bool:
        return viewer in self.readers and self._role(viewer) in SA_ROLES

    def current_sa(self, now: datetime) -> str:
        start, until = _time(self.updated_at.get("coverage")), _time(self.coverage_until)
        covered = until and now < until and (not start or start <= now)
        who = self.covering_sa if covered else self.account.get("assigned_sa")
        return who if self.can_read(who) else ""

    def set_rule(self, viewer: str, name: str, enabled: bool, now: datetime) -> None:
        if not viewer or viewer != self.current_sa(now):
            raise ValueError("Only the SA handling this workload can change their permissions.")
        if name not in RULES or type(enabled) is not bool:
            raise ValueError("Only private reminders and private AE requests have standing permissions.")
        self.rules.setdefault(viewer, {})[name] = enabled

    def apply(self, event: dict) -> bool:
        """Accept a source revision once. Only its system of record can change an agreement."""
        if event.get("account_id", self.account["id"]) != self.account["id"]:
            return False
        if event.get("workload_id", self.workload_id) != self.workload_id:
            return False
        source, kind = event.get("source"), event.get("kind")
        ref = f"{source}/{event.get('id')}"
        revision = event.get("revision")
        if not source or not event.get("id") or type(revision) is not int or revision <= self.revisions.get(ref, 0):
            return False
        # A late roster entry with a different ID must never restore revoked access.
        scope = ref if kind == "person" else kind
        if _stale(event.get("at"), self.updated_at.get(scope)):
            return False

        if kind == "coverage":
            if source != "team_roster" or not _time(event.get("until")):
                return False
            self.covering_sa = event.get("covering_sa", "")
            self.coverage_until = event["until"]
        elif kind == "access":
            if source != "team_roster" or not isinstance(event.get("readers"), list):
                return False
            self.readers = list(event["readers"])
            self.rules = {k: v for k, v in self.rules.items() if k in self.readers}
        elif kind == "person":
            who, role, internal = event["id"], event.get("role"), event.get("internal")
            if source != "team_roster" or not isinstance(role, str) or not role.strip() or type(internal) is not bool:
                return False
            person = self._person(who)
            if not person:
                return False
            updated = person | {"role": role, "internal": internal}
            self.people = [updated if p.get("id") == who else p for p in self.people]
            if not internal or role not in SA_ROLES:
                self.rules.pop(who, None)
        elif kind == "account":
            if source != "salesforce":
                return False
            self.account = self.account | {k: event[k] for k in ("assigned_sa", "ae") if k in event}
        elif kind == "milestone":
            if (
                source != "opine"
                or event.get("verified") is not True
                or event.get("state") not in {"committed", "live"}
            ):
                return False
            workloads = [
                w | {"state": event["state"], "evidence": ref} if w["id"] == self.workload_id else w
                for w in self.account["workloads"]
            ]
            self.account = self.account | {"workloads": workloads}
        elif kind == "calendar":
            start = _time(event.get("starts_at"))
            if source != "calendar" or not start:
                return False
            previous = _time(self.meeting_at)
            if start != previous:
                self.alerts.pop(self.meeting_source, None)
            if previous and start < previous:
                self.alerts[ref] = {
                    "until": event["starts_at"],
                    "reason": "The review moved earlier.",
                    "revision": revision,
                }
            self.meeting_at, self.meeting_source = event["starts_at"], ref
        else:
            for item in event.get("actions", []):
                self._agreement(item, ref, event)
            if key := event.get("fulfills"):
                self._receipt(key, ref, event)
            for question in event.get("questions", []):
                self._question(question, ref)
            if kind == "question":
                self._question(event, ref)
            self.requests.pop(ref, None)
            if event.get("commercial") is True:
                self.requests[ref] = "A commercial question needs private AE support."
            elif event.get("relationship_risk") is True:
                self.requests[ref] = "A sensitive relationship issue needs private AE support."
            self.alerts.pop(ref, None)
        if event.get("time_sensitive") is True:
            self.alerts[ref] = {
                "until": event.get("starts_at", ""),
                "reason": "Review this time-sensitive change.",
                "revision": revision,
            }
        if kind in ACCOUNT_CHANGES and _time(event.get("at")):
            self.updated_at[scope] = event["at"]
        self.revisions[ref] = revision
        return True

    def _propose(self, key: str, ref: str, event: dict, proposed: dict, reason: str) -> None:
        current = self.actions.get(key, {})
        self.proposals[key] = {
            "id": key,
            "source": ref,
            "at": event.get("at", ""),
            "reason": reason,
            "current": {k: current.get(k, "") for k in proposed},
            "proposed": proposed,
        }

    def _agreement(self, item: dict, ref: str, event: dict) -> None:
        key = item["id"]
        original = self.actions.get(key, {})
        stamp = event.get("at", "")
        if event["source"] == "opine" and _stale(stamp, original.get("last_opine_at")):
            return
        fields = {k: item.get(k, original.get(k, "")) or "" for k in ("owner", "action", "due_at")}
        if _time(fields["due_at"]) and _time(fields["due_at"]) == _time(original.get("due_at")):
            fields["due_at"] = original["due_at"]
        changes = {k: v for k, v in fields.items() if original.get(k) != v}
        # A revised promise needs its own closure evidence. A repeated mention keeps the old result.
        fields["state"] = item.get("state", "open" if changes else original.get("state", "open"))
        if "state" in item and item["state"] != original.get("state"):
            changes["state"] = item["state"]
        if event["source"] != "opine" or item.get("ambiguous"):
            if changes or item.get("ambiguous"):
                self._propose(key, ref, event, changes, "Confirm this change in Opine before following up.")
            return
        if original.get("owner") and original["owner"] != fields["owner"]:
            self._propose(key, ref, event, changes, "Confirm the new action owner before sending a reminder.")
        else:
            self.proposals.pop(key, None)
        if changes:
            self.actions[key] = {
                "id": key,
                **fields,
                "owner_role": self._role(fields["owner"]),
                "revision": event["revision"],
                "agreement": ref,
                "agreed_at": stamp,
                "evidence": ref,
            }
        self.actions[key]["last_opine_at"] = stamp
        if fields["state"] == "open" and (not fields["owner"] or not _time(fields["due_at"])):
            self._propose(key, ref, event, {}, "Who owns this action, and what date was agreed?")
        if receipt := self.unmatched.pop(key, None):
            self._receipt(key, receipt["source"], receipt)

    def _receipt(self, key: str, ref: str, event: dict) -> None:
        """Mail can arrive before the corresponding Opine record reaches the worker."""
        task = self.actions.get(key)
        stamp = event.get("at", "")
        if not task:
            if event.get("verified_received") is True and not _stale(stamp, self.unmatched.get(key, {}).get("at")):
                self.unmatched[key] = {
                    "source": ref,
                    "at": stamp,
                    "sender": event.get("sender", ""),
                    "verified_received": True,
                }
            return
        if task["state"] != "open":
            return
        if _stale(stamp, task["agreed_at"]):
            if not _time(stamp):
                self._propose(key, ref, event, {"state": "fulfilled"}, "Confirm when the promised input arrived.")
            return
        if task["owner"] and event.get("sender") == task["owner"] and event.get("verified_received") is True:
            task.update(state="fulfilled", evidence=ref)
            self.proposals.pop(task["id"], None)
        else:
            self._propose(task["id"], ref, event, {"state": "fulfilled"}, "Verify the sender and the promised input.")

    def _question(self, item: dict, ref: str) -> None:
        key = item.get("question_id") or item["id"]
        current = self.questions.get(key, {})
        answer = current.get("answer", "")
        if item.get("contradicts") or (
            answer and item.get("answer") and item["answer"] != answer and not item.get("verified")
        ):
            answer = ""
        elif item.get("verified") is True or ref.startswith("opine/"):
            answer = item.get("answer", answer)
        elif current:
            return  # Unverified repetition cannot replace the evidence for an answer.
        self.questions[key] = {
            "id": key,
            "question": item.get("question", current.get("question", "")),
            "owner": item.get("owner", current.get("owner", "")),
            "answer": answer,
            "state": "answered" if answer else "open",
            "evidence": ref,
        }

    def due(self, now: datetime) -> str:
        """Arm one durable timer. Overdue work is handled by decisions before waiting."""
        dates = [_time(self.updated_at.get("coverage")), _time(self.coverage_until)]
        dates.extend(_time(task["due_at"]) for task in self.actions.values() if task["state"] == "open")
        for alert in self.alerts.values():
            if end := _time(alert["until"]):
                dates.append(end - timedelta(days=1))
        earliest = min((d for d in dates if d and d > now), default=None)
        return earliest.astimezone(UTC).isoformat() if earliest else ""

    def decisions(self, now: datetime) -> list[dict]:
        """The Workflow filters these private effects by their stable delivery keys."""
        sa = self.current_sa(now)
        rules = self.rules.get(sa, {})
        result = []

        def add(kind, recipient, source, occurrence, reason, hold=""):
            identity = [self.workload_id, kind, recipient, occurrence]
            if not sa:
                hold = "Check the current SA assignment and access."
            elif kind != "sa_alert" and not hold and rules.get(kind) is not True:
                hold = "The current SA has not authorized this private message."
            result.append(
                {
                    "key": task_key(self.account["id"], json.dumps(identity)),
                    "kind": kind,
                    "recipient": recipient,
                    "source": source,
                    "reason": hold or reason,
                    "held": bool(hold),
                }
            )

        for source, alert in sorted(self.alerts.items()):
            end = _time(alert["until"])
            if not end or now < end <= now + timedelta(days=1):
                add("sa_alert", sa, source, [source, alert["revision"]], alert["reason"])

        ae = self.account.get("ae") or ""
        for source, reason in sorted(self.requests.items()):
            hold = "" if self._role(ae) == "account_executive" else "Confirm the assigned AE in Salesforce."
            add("ae_request", ae, source, [source, self.revisions[source]], reason, hold)

        for key, task in sorted(self.actions.items()):
            due = _time(task["due_at"])
            if task["state"] != "open" or not due or due > now:
                continue
            owner = task["owner"]
            hold = self.proposals.get(key, {}).get("reason", "")
            if self._role(owner) not in INTERNAL_ROLES:
                hold = "Confirm the owner. Customer outreach always needs approval."
            elif self._role(owner) != task["owner_role"]:
                hold = "The owner's role changed. Confirm the recipient before delivery."
            occurrence = [key, task["agreement"], task["revision"], task["due_at"]]
            add(
                "task_reminder",
                owner,
                task["agreement"],
                occurrence,
                f"Please share an update on {task['action'].replace('_', ' ')}.",
                hold,
            )
        return result

    def brief(self, viewer: str, now: datetime) -> dict:
        if not self.can_read(viewer):
            raise ValueError("This viewer does not have access to the workload.")
        return {
            "account": self.account,
            "workload_id": self.workload_id,
            "current_sa": self.current_sa(now),
            "meeting_at": self.meeting_at,
            "meeting_source": self.meeting_source,
            "coverage_until": self.coverage_until,
            "actions": list(self.actions.values()),
            "questions": list(self.questions.values()),
            "proposals": list(self.proposals.values()),
            "rules": {name: self.rules.get(viewer, {}).get(name, False) for name in RULES},
        }
