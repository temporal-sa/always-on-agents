"""The article's portfolio example: synthetic inputs, real code, real inference.

The local quote feed and compute provider make this runnable without a brokerage
account. Neither supplies canned model responses. A check pins its input, runs
the calculations in its workspace, then asks the configured model to interpret
the results and the user's remembered preferences.
"""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

PORTFOLIO_SYSTEM = """\
Review this synthetic portfolio snapshot and the calculations supplied by the
application. Use only this input. Do not invent prices, news, or trades.
Explain what changed and why the user should care, in at most three sentences.
Treat an absolute position move of 5% or more as urgent unless the user's
standing preferences specify a different notification threshold. Other findings
are routine and wait for the morning report. The application handles delivery;
you must not claim that a notification has been sent. Previous findings and
delivered messages are context for avoiding repetitive commentary. You cannot
trade or change permissions. Return the required structured finding.
"""

PORTFOLIO_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "headline": {"type": "string"},
        "summary": {"type": "string"},
        "urgency": {"type": "string", "enum": ["routine", "urgent"]},
        "symbols": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["headline", "summary", "urgency", "symbols"],
    "additionalProperties": False,
}


def example_snapshot(scenario: str = "routine") -> dict[str, Any]:
    """Fictional holdings and quotes; changing the scenario simulates a new feed event."""
    if scenario not in ("routine", "urgent"):
        raise ValueError("scenario must be routine or urgent")
    return {
        "snapshot_id": f"synthetic-{scenario}-v1",
        "as_of": "synthetic example; not live market data",
        "synthetic": True,
        "positions": [
            {"symbol": "ALFA", "quantity": 10, "previous_price": 100, "price": 92 if scenario == "urgent" else 101},
            {"symbol": "BETA", "quantity": 20, "previous_price": 50, "price": 50.5},
            {"symbol": "GAMMA", "quantity": 5, "previous_price": 200, "price": 199},
        ],
    }


def calculate(snapshot: dict[str, Any]) -> dict[str, Any]:
    """Application analysis code; validates feed data before it reaches the model."""
    if not isinstance(snapshot.get("snapshot_id"), str) or not snapshot["snapshot_id"].strip():
        raise ValueError("snapshot_id is required and must identify one immutable feed event")
    positions = snapshot.get("positions")
    if not isinstance(positions, list) or not 1 <= len(positions) <= 100:
        raise ValueError("positions must contain between 1 and 100 holdings")
    results, symbols = [], set()
    for p in positions:
        if not isinstance(p, dict):
            raise ValueError("each holding must be an object")
        symbol = p.get("symbol")
        if not isinstance(symbol, str) or not symbol or len(symbol) > 24 or symbol in symbols:
            raise ValueError("each holding needs a unique symbol of at most 24 characters")
        symbols.add(symbol)
        values = [p.get(k) for k in ("quantity", "previous_price", "price")]
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0 for v in values):
            raise ValueError("quantity, previous_price, and price must be finite positive numbers")
        try:
            quantity, previous, price = map(float, values)
        except OverflowError as err:
            raise ValueError("quantity, previous_price, and price must be finite positive numbers") from err
        if not all(map(math.isfinite, (quantity, previous, price))):
            raise ValueError("quantity, previous_price, and price must be finite positive numbers")
        value = quantity * price
        move_percent = (price / previous - 1) * 100
        if not math.isfinite(value) or not math.isfinite(move_percent):
            raise ValueError("position value and price change must be finite")
        results.append(
            {
                "symbol": symbol,
                "value": round(value, 2),
                "move_percent": round(move_percent, 2),
            }
        )
    total_value = sum(p["value"] for p in results)
    if not math.isfinite(total_value):
        raise ValueError("total portfolio value must be finite")
    return {"total_value": round(total_value, 2), "positions": results}


def snapshot_key(snapshot: dict[str, Any]) -> str:
    # Include the payload as well as the feed ID: a corrected snapshot is a new
    # notification event, while repeated checks of the same data share an ID.
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()[:24]


def alert_message_id(user_id: str, snapshot: dict[str, Any]) -> str:
    user = hashlib.sha256(user_id.encode()).hexdigest()[:16]
    return f"portfolio-alert-{user}-{snapshot_key(snapshot)}"
