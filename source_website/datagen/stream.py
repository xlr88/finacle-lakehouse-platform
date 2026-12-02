"""
Streaming event generator (Event Hubs JSON events).

make_events(n, now) returns a list of StreamEvent. Each event carries:
  body          -> the JSON string sent to Event Hubs
  partition_key -> None (round-robin) or the hot customer (partition skew)
  kind          -> which issue it represents (for the live stats / reconciliation)

Duplicates are real resends: a recently sent event is queued again and goes
out 2-20 seconds later with the SAME transaction_id (like a producer retry).
"""

import json
import random
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from . import pools
from .config import STREAM_RATE_KEYS, validate_stream

EVENT_COLUMNS = ["transaction_id", "customer_id", "account_id", "merchant_id", "merchant_name",
                 "transaction_type", "txn_amount", "currency", "transaction_timestamp"]


@dataclass
class StreamEvent:
    body: str
    partition_key: str
    kind: str
    transaction_id: str


def _ts(dt: datetime) -> str:
    # UTC, no offset - matches README_streaming example ("2026-06-20T10:05:30")
    return dt.astimezone(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds")


class StreamGenerator:
    def __init__(self, stream_cfg: dict, seed: int = None):
        self.cfg = validate_stream(stream_cfg)
        self.rng = random.Random(seed)
        self._recent = deque(maxlen=200)        # recently sent events, for resends
        self._pending = []                      # [(due_datetime, StreamEvent)]
        self._injections = deque()              # fraud scenarios waiting to go out

    def update_config(self, stream_cfg: dict):
        self.cfg = validate_stream(stream_cfg)

    # ---------- building blocks ----------
    def _payload(self, now: datetime, account_id=None, customer_id=None, merchant_id=None, amount=None,
                 ts: datetime = None) -> dict:
        if account_id is None:
            hp = self.cfg["hot_partition"]
            account_id, customer_id, _ = pools.pick_account(self.rng)
            if hp["rate"] > 0 and self.rng.random() < hp["rate"]:
                customer_id = hp["customer_id"]
                account_id = self.rng.choice(pools.CUSTOMER_ACCOUNTS[customer_id])
        if merchant_id is None:
            merchant_id, merchant_name = pools.pick_merchant(self.rng)
        else:
            merchant_name = pools.MERCHANTS[merchant_id]
        return {
            "transaction_id": str(uuid.uuid4()),
            "customer_id": customer_id,
            "account_id": account_id,
            "merchant_id": merchant_id,
            "merchant_name": merchant_name,
            "transaction_type": self.rng.choice(pools.TRANSACTION_TYPES),
            "txn_amount": round(amount if amount is not None else self.rng.uniform(10, 2500), 2),
            "currency": pools.CURRENCY,
            "transaction_timestamp": _ts(ts or now),
        }

    def _partition_key(self, payload: dict):
        hp = self.cfg["hot_partition"]
        if hp["rate"] > 0 and payload.get("customer_id") == hp["customer_id"]:
            return hp["customer_id"]
        return None

    def _event(self, payload: dict, kind: str) -> StreamEvent:
        return StreamEvent(json.dumps(payload), self._partition_key(payload), kind, payload["transaction_id"])

    def _pick_kind(self) -> str:
        u = self.rng.random()
        acc = 0.0
        for key in STREAM_RATE_KEYS:
            acc += self.cfg["rates"][key]
            if u < acc:
                return key
        return "clean"

    def _one(self, now: datetime) -> StreamEvent:
        kind = self._pick_kind()
        p = self._payload(now)
        if kind == "null_customer":
            p["customer_id"] = None
        elif kind == "null_account":
            p["account_id"] = None
        elif kind == "negative_amount":
            p["txn_amount"] = -p["txn_amount"]
        elif kind == "late_within":
            p["transaction_timestamp"] = _ts(now - timedelta(seconds=self.rng.randint(60, 180)))
        elif kind == "late_beyond":
            p["transaction_timestamp"] = _ts(now - timedelta(minutes=self.rng.randint(15, 30)))
        elif kind == "poison":
            good = json.dumps(p)
            body = self.rng.choice([good[: len(good) // 2],            # truncated JSON
                                    "not-json:" + p["transaction_id"],
                                    good.replace('"txn_amount": ', '"txn_amount": "', 1)])  # unbalanced quote
            return StreamEvent(body, None, "poison", p["transaction_id"])
        return self._event(p, kind)

    # ---------- fraud scenarios (button clicks) ----------
    def inject_high_value(self, n: int = 1):
        now = datetime.now(timezone.utc)
        for _ in range(n):
            self._injections.append(self._event(self._payload(now, amount=self.rng.uniform(10001, 50000)),
                                                "fraud_high_value"))

    def inject_rapid_burst(self, n: int = 5, customer_id: str = None):
        now = datetime.now(timezone.utc)
        customer_id = customer_id or self.rng.choice(pools.CUSTOMERS)
        account_id = self.rng.choice(pools.CUSTOMER_ACCOUNTS[customer_id])
        for i in range(n):
            p = self._payload(now, account_id=account_id, customer_id=customer_id,
                              ts=now + timedelta(seconds=i * 5))
            self._injections.append(self._event(p, "fraud_rapid_burst"))

    def inject_merchant_flood(self, n: int = 12, merchant_id: str = None):
        now = datetime.now(timezone.utc)
        merchant_id = merchant_id or self.rng.choice(pools.MERCHANT_IDS)
        for i in range(n):
            acc = self.rng.choice(pools.ACCOUNTS)
            p = self._payload(now, account_id=acc, customer_id=pools.ACCOUNT_OWNER[acc],
                              merchant_id=merchant_id, ts=now + timedelta(seconds=i * 5))
            self._injections.append(self._event(p, "fraud_merchant_flood"))

    # ---------- main entry ----------
    def make_events(self, n: int, now: datetime = None) -> list:
        now = now or datetime.now(timezone.utc)
        out = [self._one(now) for _ in range(max(0, n))]

        while self._injections:
            out.append(self._injections.popleft())

        due = [e for t, e in self._pending if t <= now]
        self._pending = [(t, e) for t, e in self._pending if t > now]
        out.extend(due)

        for ev in out:
            if ev.kind not in ("poison", "duplicate_resend"):
                self._recent.append(ev)
        # schedule resends of recent events (producer-retry duplicates)
        for _ in range(n):
            if self._recent and self.rng.random() < self.cfg["duplicate_rate"]:
                src = self.rng.choice(list(self._recent))
                dup = StreamEvent(src.body, src.partition_key, "duplicate_resend", src.transaction_id)
                self._pending.append((now + timedelta(seconds=self.rng.randint(2, 20)), dup))
        return out
