"""Thread-safe in-memory snapshot of the race for the Pit Wall dashboard.

A single ``RaceState`` is shared between the Kafka consumer thread (or the mock
generator) which writes to it, and the FastAPI websocket loop which reads
``snapshot()`` and pushes it to the browser. All access is guarded by one lock;
the write methods are tiny so contention is negligible.

Progressive reveal: ``seen_car_state`` / ``seen_pit_decisions`` flip ``True`` on
the first record from those topics. The frontend keeps the Anomaly (LAB 3) and
Agent (LAB 4) panels locked until then, so the dashboard visibly activates as the
attendee builds each stream.

``connection_error`` carries the reason the feed isn't flowing. Without it a
stale credential card produces a dashboard that loads, renders an empty grid,
reports ``live: false`` and never says why — the whole point of the field is that
``live: false`` should always be accompanied by a cause the user can read.
"""

from __future__ import annotations

import threading
import time
from collections import deque

OUR_CAR_NUMBER = 88
MAX_DECISIONS = 20


class RaceState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._telemetry: dict | None = None
        self._standings: dict[int, dict] = {}
        self._car_state: dict | None = None
        self._car_state_by_lap: dict[int, dict] = {}  # one race's laps; a new race overwrites them
        self._decisions: deque[dict] = deque(maxlen=MAX_DECISIONS)
        self.seen_car_state = False
        self.seen_pit_decisions = False
        self._last_msg_ts = 0.0
        self._connection_error: dict | None = None

    def record_error(self, code: str, detail: str) -> None:
        """Publish the reason the feed isn't flowing, for ``snapshot()``/``/healthz``.

        Called by the consumer's error classifier, not by the routing methods.
        """
        with self._lock:
            self._connection_error = {"code": code, "detail": detail, "ts": time.time()}

    def clear_error(self) -> None:
        """Drop the published error — records are arriving again.

        Deliberately cleared by data rather than kept with its timestamp: a
        transient broker blip at startup would otherwise sit on the dashboard for
        the rest of the race. A genuine auth failure is re-reported on every
        reconnect attempt, so it reappears within seconds. The warn-once terminal
        log survives either way, so nothing is actually lost.
        """
        with self._lock:
            self._connection_error = None

    def update_telemetry(self, record: dict) -> None:
        with self._lock:
            self._telemetry = record
            self._last_msg_ts = time.time()

    def update_standing(self, record: dict) -> None:
        car = record.get("car_number")
        if car is None:
            return
        with self._lock:
            self._standings[car] = record
            self._last_msg_ts = time.time()

    def update_car_state(self, record: dict) -> None:
        with self._lock:
            self._car_state = record
            if record.get("lap") is not None:
                self._car_state_by_lap[record["lap"]] = record
            self.seen_car_state = True
            self._last_msg_ts = time.time()

    def add_decision(self, record: dict) -> None:
        with self._lock:
            self._decisions.append(record)
            self.seen_pit_decisions = True
            self._last_msg_ts = time.time()

    def _shown_car_state(self) -> dict | None:
        """The car_state row for the lap of the newest decision, else the newest row.

        The agent answers a lap or so after car_state emits it, so showing each panel's newest row
        put ANOMALY (lap 24) next to PIT SOON (lap 23), then NOMINAL (lap 25) next to PIT NOW (lap 24).
        Showing the same lap in both keeps the anomaly and the call it triggered on screen together.
        """
        newest = (self._car_state or {}).get("lap")
        if self._decisions and newest is not None:
            matched = self._car_state_by_lap.get(self._decisions[-1].get("lap"))
            # Only a lap or two behind: a stopped agent, or a new race, would otherwise pin an old lap.
            if matched is not None and 0 <= newest - matched["lap"] <= 2:
                return matched
        return self._car_state

    def snapshot(self) -> dict:
        """Return a JSON-serializable view of the current race state."""
        with self._lock:
            standings = sorted(
                self._standings.values(),
                key=lambda s: s.get("position") or 999,
            )
            lap = max(
                (s.get("lap") or 0 for s in self._standings.values()),
                default=(self._telemetry or {}).get("lap", 0),
            )
            return {
                "our_car": OUR_CAR_NUMBER,
                "lap": lap,
                "telemetry": self._telemetry,
                "standings": standings,
                "car_state": self._shown_car_state(),
                "decisions": list(self._decisions),
                "reveal": {
                    "car_state": self.seen_car_state,
                    "pit_decisions": self.seen_pit_decisions,
                },
                "live": (time.time() - self._last_msg_ts) < 10 if self._last_msg_ts else False,
                "connection_error": self._connection_error,
                "ts": time.time(),
            }
