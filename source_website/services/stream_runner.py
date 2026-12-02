"""
Background producer thread for the streaming tab.

One StreamRunner per Streamlit server (cached with st.cache_resource), so the
stream keeps running while you click around the UI.
"""

import json
import threading
import time
from collections import Counter, deque
from datetime import datetime, timezone

from datagen.stream import StreamGenerator


class StreamRunner:
    def __init__(self):
        self._lock = threading.Lock()
        self._thread = None
        self._stop = threading.Event()
        self._gen = None
        self._sink = None
        self._burst_until = 0.0
        self._burst_multiplier = 1
        self._reset_stats()

    def _reset_stats(self):
        self.stats = {"started_at": None, "stopped_at": None, "sent": 0, "errors": 0,
                      "last_error": None, "sink": None, "sink_path": None}
        self.kinds = Counter()
        self.partition_keys = Counter()
        self.last_events = deque(maxlen=15)

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, stream_cfg: dict, sink):
        if self.running:
            raise RuntimeError("Stream already running")
        with self._lock:
            self._reset_stats()
            self._gen = StreamGenerator(stream_cfg)
            self._sink = sink
            self.stats["started_at"] = datetime.now(timezone.utc)
            self.stats["sink"] = getattr(sink, "name", type(sink).__name__)
            self.stats["sink_path"] = str(getattr(sink, "path", "")) or None
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="finacle-producer", daemon=True)
        self._thread.start()

    def stop(self) -> dict:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        with self._lock:
            if self._sink:
                try:
                    self._sink.close()
                except Exception:  # noqa: BLE001 - closing is best effort
                    pass
            self.stats["stopped_at"] = datetime.now(timezone.utc)
        return self.snapshot()

    def update_config(self, stream_cfg: dict):
        with self._lock:
            if self._gen:
                self._gen.update_config(stream_cfg)

    # fraud / burst buttons
    def inject(self, scenario: str):
        with self._lock:
            if not self._gen:
                return
            {"high_value": self._gen.inject_high_value,
             "rapid_burst": self._gen.inject_rapid_burst,
             "merchant_flood": self._gen.inject_merchant_flood}[scenario]()

    def burst(self, multiplier: int = 10, seconds: int = 30):
        self._burst_multiplier = multiplier
        self._burst_until = time.time() + seconds

    def _loop(self):
        carry = 0.0
        consecutive_errors = 0
        while not self._stop.is_set():
            tick = time.time()
            with self._lock:
                rate = self._gen.cfg["events_per_sec"]
                if tick < self._burst_until:
                    rate *= self._burst_multiplier
                carry += rate
                n = int(carry)
                carry -= n
                events = self._gen.make_events(n)
            try:
                if events:
                    self._sink.send(events)
                consecutive_errors = 0
                with self._lock:
                    self.stats["sent"] += len(events)
                    for ev in events:
                        self.kinds[ev.kind] += 1
                        self.partition_keys[ev.partition_key or "(round-robin)"] += 1
                        self.last_events.append({"kind": ev.kind, "partition_key": ev.partition_key,
                                                 "body": ev.body})
            except Exception as exc:  # noqa: BLE001 - surface any sink error in the UI
                consecutive_errors += 1
                with self._lock:
                    self.stats["errors"] += 1
                    self.stats["last_error"] = f"{type(exc).__name__}: {exc}"
                if consecutive_errors >= 3:
                    self._stop.set()
            self._stop.wait(max(0.0, 1.0 - (time.time() - tick)))

    def snapshot(self) -> dict:
        with self._lock:
            return {**self.stats, "running": self.running, "kinds": dict(self.kinds),
                    "partition_keys": dict(self.partition_keys), "last_events": list(self.last_events),
                    "burst_active": time.time() < self._burst_until}

    def stats_json(self) -> str:
        snap = self.snapshot()
        snap.pop("last_events", None)
        return json.dumps(snap, indent=2, default=str)
