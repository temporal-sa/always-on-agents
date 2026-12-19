"""Pure helpers for building Claude Messages API conversations.

Used both by the in-process agent loop (inside an Activity) and by the
Workflow-side loop, so they must stay deterministic and free of I/O.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, is_dataclass
from typing import Any

from temporalio.exceptions import ApplicationError

from ..domain import ModelResponse, ToolResult

# Blocks that must not be echoed back if they appear before a mid-output
# fallback boundary (see the Claude API refusal-fallback docs).
_PRE_FALLBACK_DROP = {"thinking", "redacted_thinking", "tool_use"}

# Leave room for prompts, metadata, and several payloads in one server request.
# These are teaching-sample budgets, deliberately below Temporal's payload limit.
RECENT_CONTEXT_BYTES = 128 * 1024
ACTIVE_CONTEXT_BYTES = 256 * 1024
MODEL_REQUEST_BYTES = 384 * 1024
ACTIVITY_RESULT_BYTES = 64 * 1024
APPROVAL_REPORT_BYTES = 32 * 1024
TOOL_CALL_BYTES = 128 * 1024


def serialized_size(value: Any) -> int:
    """Count the JSON bytes the default Temporal converter will serialize."""
    return len(
        json.dumps(
            value,
            default=lambda item: asdict(item) if is_dataclass(item) else _unsupported(item),
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    )


def _unsupported(value: Any) -> Any:
    raise TypeError(f"Cannot measure payload of type {type(value).__name__}")


def require_payload_budget(value: Any, limit: int, label: str) -> None:
    if serialized_size(value) > limit:
        budget = f"{limit // 1024} KiB" if limit >= 1024 else f"{limit} bytes"
        raise ApplicationError(
            f"{label} exceeds this sample's {budget} payload budget. Use a smaller request or result.",
            type="PayloadTooLarge",
            non_retryable=True,
        )


def trim_completed_turns(messages: list[dict[str, Any]], limit: int, *, preserve_from: int | None = None) -> int:
    """Evict whole oldest turns, never splitting an active tool-use/result exchange.

    Session turns begin with a plain user string. Block-list user messages are
    tool results and joined text belonging to that same turn. ``preserve_from``
    protects the current turn until it finishes; an oversized active turn fails.
    """
    removed = 0
    while messages and serialized_size(messages) > limit:
        starts = [i for i, m in enumerate(messages) if m["role"] == "user" and isinstance(m["content"], str)]
        boundary = starts[1] if len(starts) > 1 else len(messages)
        if preserve_from is not None and boundary > preserve_from:
            require_payload_budget(messages, limit, "Active agent context")
        del messages[:boundary]
        removed += boundary
        if preserve_from is not None:
            preserve_from -= boundary
    return removed


def tool_uses(content: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [b for b in content if b.get("type") == "tool_use"]


def tool_denial(use: dict[str, Any], tools: list[dict[str, Any]]) -> ToolResult | None:
    """Check the tools offered on this turn before invoking any handler."""
    if not any(tool["name"] == use["name"] for tool in tools):
        return ToolResult(use["id"], f"{use['name']} is not available here.", is_error=True)
    if not isinstance(use.get("input"), dict):
        return ToolResult(use["id"], "Tool input must be a JSON object.", is_error=True)
    return None


def final_text(content: list[dict[str, Any]]) -> str:
    return "\n".join(b["text"] for b in content if b.get("type") == "text").strip()


def replayable(content: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return assistant content in the form it should be sent back to the API.

    Thinking blocks are passed back unchanged. The only edit is the documented
    rule for a mid-output fallback: drop thinking/tool_use blocks that precede
    the final ``fallback`` block, and keep the fallback block where it was.
    """
    last_fallback = max((i for i, b in enumerate(content) if b.get("type") == "fallback"), default=-1)
    if last_fallback <= 0:
        return list(content)
    head = [b for b in content[:last_fallback] if b.get("type") not in _PRE_FALLBACK_DROP]
    return head + content[last_fallback:]


def check_stop_reason(response: ModelResponse) -> None:
    """Turn terminal model outcomes into non-retryable failures.

    A refusal survives the server-side fallback chain only if every model
    declined, and a max_tokens stop can leave a tool call half-written.
    Retrying the identical request would not help in either case.
    """
    if response.stop_reason == "refusal":
        raise ApplicationError("The model declined this request.", type="ModelRefusal", non_retryable=True)
    if response.stop_reason == "max_tokens":
        raise ApplicationError("The model hit max_tokens mid-response.", type="ModelTruncated", non_retryable=True)


def tool_result_block(result: ToolResult) -> dict[str, Any]:
    block: dict[str, Any] = {"type": "tool_result", "tool_use_id": result.tool_use_id, "content": result.content}
    if result.is_error:
        block["is_error"] = True
    return block


def approval_digest(tool_name: str, tool_input: dict[str, Any]) -> str:
    """Fingerprint of exactly what an approval authorizes: one tool, one set of parameters."""
    canonical = json.dumps({"tool": tool_name, "input": tool_input}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]
