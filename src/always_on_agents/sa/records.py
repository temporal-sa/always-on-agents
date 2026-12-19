"""Local substitutes for read-only sources and a private delivery provider.

The Workflow gets normalized facts and immutable references. Retrieve documents
only for the current reader. No local file represents a pending job or timer.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from pathlib import Path

from ..agent.assistant_state import task_key
from ..store import AppStore
from .state import Workload


def sample() -> dict:
    return json.loads(Path(__file__).with_name("fernbridge.json").read_text())


def workload(data: dict, workload_id: str) -> Workload:
    return Workload(
        data["account"],
        workload_id,
        data["people"],
        data["authorized_sa_readers"],
        rules={person: rules.copy() for person, rules in data.get("standing_rules", {}).items()},
    )


# Only these normalized fields may be shared with every SA assigned to a workload.
EVENT_FIELDS = {
    "account_id",
    "workload_id",
    "source",
    "kind",
    "at",
    "id",
    "fulfills",
    "sender",
    "starts_at",
    "until",
    "covering_sa",
    "assigned_sa",
    "ae",
    "role",
    "state",
    "question_id",
    "question",
    "answer",
    "owner",
}
FLAGS = {
    "verified_received",
    "commercial",
    "relationship_risk",
    "time_sensitive",
    "comparison",
    "verified",
    "contradicts",
    "internal",
    "ambiguous",
}
ACTION_FIELDS = {"id", "action", "owner", "due_at", "state"}
QUESTION_FIELDS = {"id", "question_id", "owner", "question", "answer"}


def _fields(record: dict, fields: set[str]) -> dict:
    if not isinstance(record, dict) or not record.get("id"):
        raise ValueError("Every record needs a stable source ID.")
    if "readers" in record and not ("kind" in fields and record.get("kind") == "access"):
        raise ValueError("Keep restricted evidence at the source.")
    result = {k: v for k, v in record.items() if k in fields or k in FLAGS}
    for name, value in result.items():
        if not isinstance(value, bool if name in FLAGS else str):
            raise ValueError(f"Invalid evidence field {name}.")
    return result


def facts(event: dict) -> dict:
    """Keep raw transcripts and file contents at the provider, even inside actions."""
    result = _fields(event, EVENT_FIELDS)
    revision = event.get("revision")
    if not result.get("kind") or not result.get("source") or type(revision) is not int or revision < 1:
        raise ValueError("Expected a source, event kind and positive revision.")
    result["revision"] = revision
    for name, fields in (("actions", ACTION_FIELDS), ("questions", QUESTION_FIELDS)):
        if name in event:
            if not isinstance(event[name], list):
                raise ValueError(f"Expected a list of {name}.")
            result[name] = [_fields(item, fields) for item in event[name]]
    if result["kind"] == "access":
        readers = event.get("readers")
        if not isinstance(readers, list) or not all(isinstance(r, str) for r in readers):
            raise ValueError("Expected a list of authorized readers.")
        result["readers"] = readers
    return result


def reference(event: dict) -> str:
    return f"{event['source']}/{event['id']}"


def technical_plan(data: dict, view: dict) -> dict:
    if data["account"]["id"] != view["account"]["id"]:
        raise ValueError("Configure a read-only source adapter for this account.")
    return data["plans"][view["workload_id"]]


def source_view(data: dict, view: dict, viewer: str) -> dict:
    """Project the authorized account conversation and metadata, never file bodies."""
    plan = technical_plan(data, view)
    conversation = []
    for event in data["events"]:
        source = reference(event)
        if view["revisions"].get(source, 0) < event["revision"]:
            continue
        if viewer not in event.get("readers", data["authorized_sa_readers"]):
            continue
        header = {"source": source, "at": event["at"]}
        for statement in event.get("statements", []):
            conversation.append(header | statement)
        if event.get("text"):
            conversation.append(header | {"speaker": event["sender"], "text": event["text"]})
        if event.get("starts_at"):
            conversation.append(header | {"speaker": "Calendar", "text": "Review scheduled for " + event["starts_at"]})
    files = []
    for item in data["source_files"]:
        if viewer not in item["readers"] or item["workload_id"] != view["workload_id"]:
            continue
        files.append({"id": item["id"], "name": item["name"], "shareable": item.get("shareable", False)})
    return {**plan, "conversation": conversation, "files": files}


def identity(value: dict) -> str:
    return task_key("sa", json.dumps(value, sort_keys=True))


class Records:
    """Immutable content and receipts. An uncertain write can rejoin by key."""

    def __init__(self, store: AppStore):
        self.store = store
        self.folder = store.data_dir / "sa"

    def _path(self, key: str) -> Path:
        if not re.fullmatch("[a-f0-9]{64}", key):
            raise ValueError("Invalid record reference.")
        return self.folder / key

    def read(self, key: str) -> dict:
        return json.loads(self._path(key).read_text())

    def save(self, value: dict, *, key: str = "") -> str:
        """Publish a complete file atomically, even when two attempts overlap."""
        key = key or identity(value)
        target = self._path(key)
        self.folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=self.folder, mode="w", delete=False) as temp:
            json.dump(value, temp)
        try:
            os.link(temp.name, target)
        except FileExistsError:
            pass  # The first committed result wins.
        finally:
            Path(temp.name).unlink(missing_ok=True)
        return key

    def follow_up(self, user: str, event_id: str, view: dict, viewer: str, note: str) -> str:
        """Bind a retried handoff to the same reader, workload and exact note."""
        key = identity({"owner": user, "follow_up": event_id})
        question = {
            "viewer": viewer,
            "workload": view["workflow_id"],
            "text": note,
            "follow_up": True,
            "revision": view["revision"],
        }
        self.save(question, key=key)
        if self.read(key) != question:
            raise ValueError("The note, destination or account evidence changed. Review and submit a new note.")
        return key

    def draft(self, view: dict, viewer: str, body: str, recipient: str, attachments: list[str]) -> dict:
        data = sample()
        sources = source_view(data, view, viewer)
        if not recipient or recipient != sources.get("customer") or not body.strip():
            raise ValueError("Verify the customer recipient and final text.")
        allowed = {f["id"] for f in sources["files"] if f["shareable"]}
        if not set(attachments) <= allowed:
            raise ValueError("A file is not approved for customer sharing.")
        payload = {
            "account_id": view["account"]["id"],
            "workload_id": view["workload_id"],
            "revision": view["revision"],
            "author": viewer,
            "body": body.strip(),
            "recipient": recipient,
            "attachments": sorted(set(attachments)),
            "channel": "email",
            "versions": {item["id"]: identity(item) for item in data["source_files"] if item["id"] in attachments},
        }
        return {"digest": self.save(payload), "author": viewer, "revision": view["revision"], "status": "pending"}

    def file(self, view: dict, viewer: str, name: str) -> bytes:
        research = view["research"]
        if research["status"] == "ready" and name in research["files"]:
            workspace, snapshot = research["workspace"], research["snapshot_id"]
            if (
                name not in {"README.md", "comparison.json", "architecture.mmd", "benchmark.py"}
                or not re.fullmatch(r"comparison-[0-9a-f]{32}", workspace)
                or not re.fullmatch(re.escape(workspace) + r"-[0-9a-f-]{36}", snapshot)
            ):
                raise FileNotFoundError("Invalid comparison file.")
            return (self.store.snapshot_dir(workspace, snapshot) / name).read_bytes()
        data = sample()
        allowed = source_view(data, view, viewer)["files"]
        if any(f["id"] == name for f in allowed):
            return next(f["content"].encode() for f in data["source_files"] if f["id"] == name)
        raise FileNotFoundError("This file is unavailable.")

    def render(self, view: dict, viewer: str) -> dict:
        result = view | source_view(sample(), view, viewer)
        result["answers"] = [self.read(ref) for ref in view["answers"]]
        result["proposals"] = list(view["proposals"])
        for ref, answer in zip(view["answers"], result["answers"], strict=True):
            if answer.get("prototype"):
                answer["ref"] = ref
            for item in answer.get("suggestions", []):
                current = next((a for a in view["actions"] if a["id"] == item["existing_id"]), {})
                result["proposals"].append(
                    {
                        "source": "notes/" + ref[:8],
                        "at": answer["at"],
                        "current": current,
                        "proposed": {k: item[k] for k in ("action", "owner", "due_at")},
                        "reason": "Confirm this meeting action in Opine.",
                    }
                )
        if view["draft"]:
            result["draft"] = self.read(view["draft"]["digest"]) | view["draft"]
        return result
