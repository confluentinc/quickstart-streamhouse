"""River Air flight recovery app: operations and passenger views over Lightning Tables.

Reads current state through Lightning Queries (the Global API key stays server-side;
the browser only talks to this backend). Passenger selections and bookings are written
back to the passenger_recommendations topic through Kafka, and show up on the next read.

Run:
    uv run airport-app                 # http://127.0.0.1:8000
    uv run airport-app --port 9000
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import html
import json
import os
import secrets
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs

import requests
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from scripts import setup_rtce as rtce
from scripts import workshop_checks
from scripts.airport_datagen import CONNECTION_MINUTES, HUB, OFFERS, SEATS, TELEMETRY, Publisher
from scripts.local_port import ensure_port_free
from scripts.terraform import extract_kafka_credentials, get_project_root

STATIC = Path(__file__).parent / "static"
PAGE_SIZE = rtce.LIGHTNING_MAX_ROWS
WINDOW_BEFORE = timedelta(hours=18)
WINDOW_AFTER = timedelta(hours=6)
DELAYED_MINUTES = 15
STAGES = {"BOARDING": 1, "DEPARTED": 2, "LANDED": 2}  # how far along a flight's day is; earlier statuses are 0
# On AWS Lambda (the always-on demo) the settings secret's ARN, since Lambda can't put a secret's keys in the
# environment the way ECS does. Unset everywhere else.
SETTINGS_SECRET_ARN = "STREAMHOUSE_SETTINGS_SECRET_ARN"


def _lightning_error(topic: str, status: int, body: str) -> str:
    """What a failed Lightning query says; a topic with no Lightning Table yet names the workshop step to do."""
    if "FE_CUSTOMER_NOT_FOUND" in body or "FE_TABLE_NOT_FOUND" in body:
        return (
            f"{topic} has no Lightning Table yet. Enable it in the Console (Lab 3, steps 1 and 2), "
            "or run `uv run workshop-status`."
        )
    return f"Lightning query returned HTTP {status}: {body[:300]}"


class Deployment:
    """Lazily-loaded Lightning connection details for the live deployment.

    Everything comes from terraform state + credentials.env, like setup-rtce, so the
    app targets whatever was deployed with no extra configuration.
    """

    def __init__(self) -> None:
        self._infra: dict[str, str] | None = None
        self._rtce_key: str | None = None
        self._rtce_secret: str | None = None

    def _load_rtce(self) -> None:
        if self._infra is not None:
            return
        env_id = os.environ.get("STREAMHOUSE_ENVIRONMENT_ID")
        cluster_id = os.environ.get("STREAMHOUSE_CLUSTER_ID")
        region = os.environ.get("STREAMHOUSE_REGION")
        key = os.environ.get(rtce._CRED_KEY)
        secret = os.environ.get(rtce._CRED_SECRET)
        if env_id and cluster_id and region and key and secret:  # running on AWS: no credentials.env
            self._rtce_key, self._rtce_secret = key, secret
            org_id = os.environ.get("STREAMHOUSE_ORGANIZATION_ID", "")
            self._infra = {
                "cloud": "aws",
                "env_id": env_id,
                "cluster_id": cluster_id,
                "region": region,
                "org_id": org_id,
            }
            return
        creds_file = rtce._find_credentials_file()
        creds = rtce._load_env_file(creds_file)
        infra = rtce._get_infra(creds_file)
        self._rtce_key = creds.get(rtce._CRED_KEY, "")
        self._rtce_secret = creds.get(rtce._CRED_SECRET, "")
        if not self._rtce_key or not self._rtce_secret:
            raise HTTPException(
                status_code=503,
                detail=(
                    f"No RTCE/Lightning Global API key in credentials.env "
                    f"({rtce._CRED_KEY}). Run `uv run setup-rtce` first."
                ),
            )
        self._infra = infra

    @property
    def lightning_url(self) -> str:
        self._load_rtce()
        region = self._infra["region"]
        cloud = self._infra.get("cloud", "aws").lower()
        return f"https://sql.{region}.{cloud}.confluent.cloud/query/v1alpha1"

    def lightning_query(
        self,
        topic: str,
        key: str | None = None,
        limit: int = PAGE_SIZE,
        where=(),
        order_by: tuple[str, str] | None = None,
    ) -> list[dict]:
        """Run one Lightning Query; rows come back with lowercase column names."""
        query = rtce._build_lightning_query(topic, key=key, limit=limit, where=where, order_by=order_by)
        self._load_rtce()
        try:
            resp = requests.post(
                self.lightning_url,
                auth=(self._rtce_key, self._rtce_secret),
                json={
                    "catalog_name": self._infra["env_id"],
                    "database_name": self._infra["cluster_id"],
                    "query": query,
                },
                timeout=15,
            )
        except requests.RequestException as exc:
            print(f"Lightning request failed: {exc}", flush=True)
            raise HTTPException(status_code=502, detail=f"Lightning request failed: {exc}") from exc
        if resp.status_code == 400 and "DP_TABLE_NOT_AVAILABLE" in resp.text:
            return []  # an enabled topic with no data yet: the datagen hasn't started (or the table is still loading)
        if resp.status_code != 200:
            detail = _lightning_error(topic, resp.status_code, resp.text)
            print(detail, flush=True)
            raise HTTPException(status_code=502, detail=detail)
        body = resp.json().get("result", {})
        columns = [c["name"].lower() for c in body.get("schema", {}).get("columns", [])]
        return [dict(zip(columns, row, strict=False)) for row in body.get("data", [])]

    def lightning_scan(self, topic: str, where=(), *, keep_key_versions: bool = False) -> list[dict]:
        """Return every matching row by paging on KEY, since each query caps at 200 rows."""
        rows: list[dict] = []
        last: str | None = None
        while True:
            conditions = [*where, ("key", ">", last)] if last is not None else list(where)
            page = self.lightning_query(topic, limit=PAGE_SIZE, where=conditions, order_by=("key", "ASC"))
            if len(page) < PAGE_SIZE:
                return rows + page
            next_last = page[-1].get("key")
            if next_last is None or next_last == last:
                return rows + page
            if keep_key_versions:
                # A full page can cut through the versions of its final key.
                rows.extend(row for row in page if row.get("key") != next_last)
                rows.extend(self.lightning_query(topic, key=next_last, where=where))
            else:
                rows.extend(page)
            last = next_last


deployment = Deployment()
_pool = ThreadPoolExecutor(max_workers=8)  # runs a request's independent Lightning reads side by side
_publisher: Publisher | None = None
app = FastAPI(title="River Air flight recovery", docs_url=None, redoc_url=None)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _rows(
    topic: str, key: str | None = None, limit: int = PAGE_SIZE, where=(), order_by: tuple[str, str] | None = None
) -> list[dict]:
    return deployment.lightning_query(topic, key=key, limit=limit, where=where, order_by=order_by)


def _int(value) -> int:
    if value in (None, ""):
        return 0
    return int(Decimal(str(value)))


def _timestamp(value) -> datetime | None:
    """Parse None, a datetime, epoch millis, or a Lightning string to naive UTC."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.replace(tzinfo=None)
    if isinstance(value, (int, float)) or str(value).isdigit():
        return datetime.fromtimestamp(int(value) / 1000, timezone.utc).replace(tzinfo=None)
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc)
    return parsed.replace(tzinfo=None)


def _get_publisher() -> Publisher:
    global _publisher
    if _publisher is None:
        _publisher = Publisher(extract_kafka_credentials("aws", get_project_root()), dry_run=False)
    return _publisher


def _write_offer(offer: dict) -> None:
    hotel_cost = offer.get("hotel_cost")
    publisher = _get_publisher()
    publisher.publish(
        OFFERS,
        offer["key"],
        {
            "passenger_id": offer["passenger_id"],
            "recommended_flight_id": offer["recommended_flight_id"],
            "hotel_name": offer.get("hotel_name") or None,
            "status": offer["status"],
            "hotel_cost": Decimal(str(hotel_cost)) if hotel_cost not in (None, "") else None,
            "impacted_at": _timestamp(offer.get("impacted_at")),
            "recommended_at": _timestamp(offer.get("recommended_at")),
        },
    )
    publisher.flush()


def _passenger_offers(passenger_id: str) -> list[dict]:
    return sorted(_rows(OFFERS, limit=3, where=[("passenger_id", "=", passenger_id)]), key=lambda row: row["key"])


def _hotels() -> dict[str, dict]:
    """Each hotel's latest row by name.

    Lightning keeps every version of an upsert row and returns them capped at 200 and in no useful order, so
    unordered reads soon show an old room count or lose a hotel. Newest first, the first row per hotel is its
    current one. A deployment from before hotel_inventory had as_of rejects the ordering; it falls back to the
    unordered read, which is right until the topic holds more than 200 updates.
    """
    try:
        rows = _rows("hotel_inventory", order_by=("as_of", "DESC"))
    except HTTPException:
        rows = _rows("hotel_inventory")
    latest: dict[str, dict] = {}
    for row in rows:
        latest.setdefault(row["key"], row)
    return latest


def _hotel_options() -> list[dict]:
    """Every hotel's rooms left and rate, cheapest first (the order select_offer replaces a sold-out hotel in)."""
    return sorted(
        ({**row, "available_rooms": _int(row.get("available_rooms"))} for row in _hotels().values()),
        key=lambda row: Decimal(str(row["nightly_rate"])),
    )


# Every flight starts or ends at SFO: an arrival's time at SFO is its scheduled arrival, a departure's its scheduled
# departure. The day's board and its paging go by that time.
SFO_TIME = (("destination", "scheduled_arrival"), ("origin", "scheduled_departure"))


def _sfo_time(row: dict):
    return row.get("scheduled_arrival") if row.get("destination") == HUB else row.get("scheduled_departure")


def _scheduled_rows(topic: str, start: datetime, end: datetime) -> list[dict]:
    """Every row at SFO in [start, end): arrivals by scheduled arrival, departures by scheduled departure.

    Each side pages on its own column past Lightning's 200-row cap.
    """
    rows: dict[tuple, dict] = {}
    for side, column in SFO_TIME:
        since = start
        while True:
            page = _rows(
                topic,
                where=[(side, "=", HUB), (column, ">=", since), (column, "<", end)],
                order_by=(column, "ASC"),
            )
            rows.update((tuple(row.items()), row) for row in page)  # each page repeats the last one's final time
            last = _timestamp(page[-1].get(column)) if page else None
            if len(page) < PAGE_SIZE or last is None or last == since:
                break
            since = last
    return list(rows.values())


def _live_copies(flights: list[dict], impact: dict[str, dict]) -> list[dict]:
    """One row per flight.

    After Lightning is enabled on flight_status, it can keep a frozen copy of a flight's row beside the live
    one, and no column tells them apart. The copy whose delay flight_impact reports wins, since Flink keeps
    flight_impact from the live topic. Until Flink catches up with a change, the copy furthest along wins.
    """
    copies: dict[str, list[dict]] = {}
    for row in flights:
        copies.setdefault(row["key"], []).append(row)
    chosen = []
    for key, rows in copies.items():
        reported = impact.get(key, {}).get("delay_minutes")
        matching = [row for row in rows if reported not in (None, "") and row["delay_minutes"] == _int(reported)]
        chosen.append(
            max(
                matching or rows,
                key=lambda row: (STAGES.get(row.get("status"), 0), row["estimated_arrival"] or datetime.min),
            )
        )
    return chosen


def _flights(
    key: str | None = None,
    window: tuple[datetime, datetime] | None = None,
    keys: set[str] | None = None,
) -> list[dict]:
    """One flight, or every flight scheduled in a (start, end) window, one row each in scheduled order.

    Status and delay come from flight_status (live within seconds), the at-risk count from flight_impact
    (about a minute behind).
    """

    def read(topic: str) -> list[dict]:
        # A key lookup asks for more than one row because flight_status can hold a stale copy (_live_copies).
        if key is not None:
            return _rows(topic, key=key, limit=10)
        if keys is not None:
            return deployment.lightning_scan(topic, where=[("key", "IN", sorted(keys))]) if keys else []
        return _scheduled_rows(topic, *window)

    impact = _pool.submit(read, "flight_impact")
    flights = []
    for row in read("flight_status"):
        # The arrival delay; a flight leaving SFO is late by the same minutes at both ends.
        scheduled, estimated = _timestamp(row.get("scheduled_arrival")), _timestamp(row.get("estimated_arrival"))
        delay = round((estimated - scheduled) / timedelta(minutes=1)) if scheduled and estimated else 0
        flights.append({**row, "estimated_arrival": estimated, "delay_minutes": delay})
    impact = {row["key"]: row for row in impact.result()}
    flights = sorted(
        _live_copies(flights, impact),
        key=lambda row: (_timestamp(_sfo_time(row)) or datetime.min, row["key"]),
    )
    return [
        {**row, "affected_passengers": _int(impact.get(row["key"], {}).get("affected_passengers"))} for row in flights
    ]


def _current_passengers(rows: list[dict]) -> list[dict]:
    """Resolve duplicate Lightning rows against the current estimates for both legs."""
    groups: dict[str, list[dict]] = {}
    for row in rows:
        groups.setdefault(row["key"], []).append(row)
    flight_ids = {
        row[field]
        for copies in groups.values()
        if len(copies) > 1
        for row in copies
        for field in ("inbound_flight_id", "connecting_flight_id")
        if row.get(field)
    }
    flights = {flight["key"]: flight for flight in _flights(keys=flight_ids)} if flight_ids else {}

    def distance(row: dict) -> tuple:
        inbound = _timestamp(row.get("inbound_estimated_arrival"))
        current_inbound = flights.get(row.get("inbound_flight_id"), {}).get("estimated_arrival")
        current_onward = _timestamp(flights.get(row.get("connecting_flight_id"), {}).get("estimated_departure"))
        minutes = row.get("connection_minutes")
        inbound_gap = abs((inbound - current_inbound).total_seconds()) if inbound and current_inbound else 0
        onward_gap = 0
        if inbound and current_onward and minutes not in (None, ""):
            onward = inbound + timedelta(minutes=_int(minutes))
            onward_gap = abs((onward - current_onward).total_seconds())
        missing_estimate = inbound is None or (current_onward is not None and minutes in (None, ""))
        return (missing_estimate, inbound_gap + onward_gap, inbound_gap, row.get("risk") != "HIGH")

    return [min(copies, key=distance) if len(copies) > 1 else copies[0] for copies in groups.values()]


def _passenger_state(passenger_id: str) -> dict:
    rows = _rows("passenger_state", key=passenger_id)
    if not rows:
        raise HTTPException(status_code=404, detail="Passenger not found")
    return _current_passengers(rows)[0]


def _eligible_offer_ids(passenger: dict, offers: list[dict]) -> set[str]:
    if not offers or not passenger.get("inbound_flight_id"):
        return set()
    inbound_id = passenger["inbound_flight_id"]
    flight_ids = {offer["recommended_flight_id"] for offer in offers if offer.get("recommended_flight_id")}
    flights = {row["key"]: row for row in _flights(keys={inbound_id, *flight_ids})}
    inbound_eta = flights.get(inbound_id, {}).get("estimated_arrival")
    if not inbound_eta:
        return set()
    earliest = max(inbound_eta + timedelta(minutes=CONNECTION_MINUTES), _now())
    eligible = set()
    for offer in offers:
        flight = flights.get(offer.get("recommended_flight_id"), {})
        departure = _timestamp(flight.get("estimated_departure"))
        if (
            departure
            and departure >= earliest
            and flight.get("status") not in {"CANCELLED", "DEPARTED"}
            and flight.get("origin") == HUB
            and flight.get("destination") == passenger.get("final_destination")
        ):
            eligible.add(offer["key"])
    return eligible


_telemetry_failure: list[str | None] = [None]  # last logged failure, so a 2.5 s poll logs it once


NO_FLIGHTS_NOTICE = (
    "No flights yet. If the datagen isn't running, start it in a second terminal: uv run airport-datagen --skip-history"
)
TELEMETRY_NOTICE = "Flight positions need the flight_telemetry Lightning Table. Enable it in the Console."


def _telemetry(now: datetime) -> tuple[dict[str, dict], str | None]:
    """The latest reading of each flight heard from in the last two minutes, keyed by flight.

    Also returns a notice for the dashboard's status line when the readings can't be read.
    """
    try:
        rows = deployment.lightning_scan(
            TELEMETRY, [("as_of", ">=", now - timedelta(minutes=2))], keep_key_versions=True
        )
    except HTTPException as exc:
        # Without telemetry the map shows planes at their origin airports, so the rest of the dashboard still works.
        message = f"Telemetry unavailable, the map waits for it: {exc.detail}"
        if message != _telemetry_failure[0]:
            _telemetry_failure[0] = message
            print(message, flush=True)
        return {}, TELEMETRY_NOTICE
    _telemetry_failure[0] = None
    latest: dict[str, dict] = {}
    for row in rows:
        kept = latest.get(row["key"])
        if kept is None or (_timestamp(row.get("as_of")) or datetime.min) > (
            _timestamp(kept.get("as_of")) or datetime.min
        ):
            latest[row["key"]] = row
    return latest, None


@app.get("/api/state")
def state():
    now = _now()
    telemetry = _pool.submit(_telemetry, now)
    booked = _pool.submit(
        deployment.lightning_scan, OFFERS, [("status", "=", "BOOKED"), ("recommended_at", ">=", now - WINDOW_BEFORE)]
    )
    flights = _flights(window=(now - WINDOW_BEFORE, now + WINDOW_AFTER))
    booked = booked.result()
    telemetry, notice = telemetry.result()
    if not flights:
        notice = NO_FLIGHTS_NOTICE

    # Most passengers at risk first, then the longest delay, so a flight stranding connections leads the list.
    def biggest_impact(row):
        return (-row["affected_passengers"], -row["delay_minutes"], row.get("key") or "")

    def flying(row):
        return telemetry.get(row["key"], {}).get("stage") not in (None, "LANDED")

    # In the air: what's flying now. Biggest delays: what's flying or still to leave and at least DELAYED_MINUTES
    # late; a landed arrival or a departure that's left and stopped reporting is done.
    in_air = sorted((row for row in flights if flying(row)), key=biggest_impact)
    delays = sorted(
        (
            row
            for row in flights
            if row["delay_minutes"] >= DELAYED_MINUTES
            and (flying(row) or row.get("status") in ("ON_TIME", "DELAYED", "BOARDING"))
        ),
        key=biggest_impact,
    )[:10]
    return {
        "now": now,
        "flights": flights,
        "delays": delays,
        "in_air": in_air,
        "telemetry": telemetry,
        "notice": notice,
        "counts": {
            "affected": sum(row["affected_passengers"] for row in flights),
            "booked": len(booked),
            "flights": len(flights),
            "delayed": sum(1 for row in flights if row["delay_minutes"] >= DELAYED_MINUTES),
        },
    }


@app.get("/api/flight/{flight_id}")
def flight(flight_id: str):
    rows = _flights(key=flight_id)
    if not rows:
        raise HTTPException(status_code=404, detail="Flight not found")
    row = rows[0]
    row["arrival"] = row.get("destination") == HUB
    # An arrival carries its passengers' inbound leg; a departure carries the ones connecting onto it.
    leg = "inbound" if row["arrival"] else "connecting"
    passengers = _current_passengers(
        deployment.lightning_scan(
            "passenger_state", where=[(f"{leg}_flight_id", "=", flight_id)], keep_key_versions=True
        )
    )
    for passenger in passengers:
        passenger["seat"] = passenger.get(f"{leg}_seat")
    passengers.sort(key=lambda row: (row.get("risk") != "HIGH", row.get("key") or ""))
    return {"flight": row, "passengers": passengers, "seats": SEATS}


@app.get("/api/passenger/{passenger_id}")
def passenger(passenger_id: str):
    row = _passenger_state(passenger_id)
    offers = _passenger_offers(passenger_id)
    active = [offer for offer in offers if offer.get("status") in {"OFFERED", "SELECTED"}]
    eligible = _eligible_offer_ids(row, active)
    visible = [offer for offer in offers if offer not in active or offer["key"] in eligible]
    return {"passenger": row, "offers": visible, "hotels": _hotel_options()}


@app.post("/api/passenger/{passenger_id}/select/{offer_id}")
def select_offer(passenger_id: str, offer_id: str):
    offers = _passenger_offers(passenger_id)
    chosen = next((row for row in offers if row["key"] == offer_id), None)
    if chosen is None or chosen.get("status") not in {"OFFERED", "SELECTED"}:
        raise HTTPException(status_code=409, detail="Offer is unavailable")
    if offer_id not in _eligible_offer_ids(_passenger_state(passenger_id), [chosen]):
        raise HTTPException(status_code=409, detail="Offer is unavailable")
    if chosen.get("hotel_name"):
        hotels = _hotels()
        hotel = hotels.get(chosen["hotel_name"])
        if not hotel or _int(hotel.get("available_rooms")) < 1:
            available = sorted(
                (row for row in hotels.values() if _int(row.get("available_rooms")) > 0),
                key=lambda row: Decimal(str(row["nightly_rate"])),
            )
            # The passenger's other offer keeps its hotel, so the replacement is a third hotel when one has rooms.
            other = {
                row.get("hotel_name")
                for row in offers
                if row is not chosen and row.get("status") in {"OFFERED", "SELECTED"}
            }
            options = [row for row in available if row["key"] not in other] or available
            if not options:
                raise HTTPException(status_code=409, detail="No hotel rooms available")
            sold_out = chosen["hotel_name"]
            chosen["hotel_name"] = options[0]["key"]
            chosen["hotel_cost"] = options[0]["nightly_rate"]
            chosen["status"] = "OFFERED"  # the passenger picks again from the new options
            _write_offer(chosen)
            return {**chosen, "sold_out_hotel": sold_out}
    chosen["status"] = "SELECTED"
    _write_offer(chosen)
    return chosen


@app.post("/api/passenger/{passenger_id}/book/{offer_id}")
def book_offer(passenger_id: str, offer_id: str):
    offers = _passenger_offers(passenger_id)
    chosen = next((row for row in offers if row["key"] == offer_id), None)
    if chosen is None or chosen.get("status") != "SELECTED":
        raise HTTPException(status_code=409, detail="Select this offer first")
    if offer_id not in _eligible_offer_ids(_passenger_state(passenger_id), [chosen]):
        raise HTTPException(status_code=409, detail="Offer is unavailable")
    if chosen.get("hotel_name"):
        hotel = _hotels().get(chosen["hotel_name"], {})
        if _int(hotel.get("available_rooms")) < 1:
            raise HTTPException(status_code=409, detail="Hotel sold out; select again for an alternative")
    chosen["status"] = "BOOKED"
    _write_offer(chosen)
    for offer in offers:
        if offer["key"] != offer_id and offer.get("status") in {"OFFERED", "SELECTED"}:
            offer["status"] = "CLOSED"
            _write_offer(offer)
    return chosen


def _basic_auth_password(header: str | None) -> str | None:
    """Return the password from an `Authorization: Basic` header, or None when it is missing or malformed."""
    if not header or not header.lower().startswith("basic "):
        return None
    try:
        decoded = base64.b64decode(header[len("basic ") :], validate=True).decode("utf-8")
    except ValueError:
        return None
    _, colon, password = decoded.partition(":")
    return password if colon else None


SESSION_COOKIE = "river_air_session"
SESSION_DAYS = 30
LOGIN_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>River Air sign in</title>
<style>
body{margin:0;min-height:100vh;display:grid;place-items:center;background:#050912;color:#eaf0fb;
font:15px/1.45 Inter,ui-sans-serif,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
form{width:min(340px,calc(100vw - 32px));padding:28px;background:#0c1428;
border:1px solid rgba(148,163,184,.24);border-radius:14px}
img{height:40px;display:block;margin-bottom:14px}
h1{font-size:20px;margin:0 0 18px}
label{display:block;color:#93a1c0;margin-bottom:6px}
input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:8px;border:1px solid rgba(148,163,184,.24);
background:#0a1122;color:#eaf0fb;font:inherit}
button{width:100%;margin-top:16px;padding:10px;border:0;border-radius:8px;font:inherit;font-weight:600;color:#050912;
cursor:pointer;background:linear-gradient(90deg,#22d3ee,#60a5fa 50%,#a78bfa)}
.error{color:#fb7185;margin:0 0 12px}
</style></head><body>
<form method="post" action="/login">
<input type="hidden" name="next" value="%NEXT%">
<img src="/static/river-air-logo.svg" alt="River Air">
<h1>River Air flight board</h1>
%ERROR%<label for="password">Password</label>
<input id="password" name="password" type="password" autocomplete="current-password" autofocus required>
<button type="submit">Sign in</button>
</form></body></html>"""
PUBLIC_PATHS = {"/static/river-air-logo.svg"}
# Where sign-in may send people back to. Anything else goes to the board, so the form can't redirect off-site.
SIGN_IN_RETURNS = {"/", "/presenter"}


def _login_page(error: str = "", next_path: str = "/") -> Response:
    message = f'<p class="error">{error}</p>' if error else ""
    next_path = next_path if next_path in SIGN_IN_RETURNS else "/"
    return Response(
        LOGIN_PAGE.replace("%ERROR%", message).replace("%NEXT%", next_path),
        status_code=401 if error else 200,
        media_type="text/html",
        headers={"Cache-Control": "no-store"},
    )


def _session_token(password: str) -> str:
    return hmac.new(password.encode(), b"river-air-flight-board", hashlib.sha256).hexdigest()


def _same(supplied: str, expected: str) -> bool:
    return secrets.compare_digest(supplied.encode(), expected.encode())


@app.middleware("http")
async def recheck_the_page(request: Request, call_next):
    """The page and its scripts revalidate on every load (ETag), so a new deploy never pairs a cached app.js
    with a new index.html."""
    response = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"
    return response


@app.middleware("http")
async def require_app_password(request: Request, call_next):
    """When APP_PASSWORD is set, every path needs HTTP Basic auth (any username, that password) or a sign-in cookie."""
    expected = os.environ.get("APP_PASSWORD")
    if not expected:
        return await call_next(request)
    path = request.url.path
    if request.method == "POST" and path == "/login":
        form = parse_qs((await request.body()).decode("utf-8", errors="replace"))
        next_path = form.get("next", ["/"])[0]
        next_path = next_path if next_path in SIGN_IN_RETURNS else "/"
        if _same(form.get("password", [""])[0], expected):
            response = Response(status_code=303, headers={"Location": next_path})
            response.set_cookie(
                SESSION_COOKIE,
                _session_token(expected),
                max_age=SESSION_DAYS * 86400,
                path="/",
                httponly=True,
                secure=True,
                samesite="lax",
            )
            return response
        return _login_page("Wrong password", next_path)
    if path == "/logout":
        response = Response(status_code=303, headers={"Location": "/"})
        response.delete_cookie(SESSION_COOKIE, path="/")
        return response
    cookie = request.cookies.get(SESSION_COOKIE)
    if cookie is not None and _same(cookie, _session_token(expected)):
        return await call_next(request)
    supplied = _basic_auth_password(request.headers.get("Authorization"))
    if supplied is not None and _same(supplied, expected):
        return await call_next(request)
    if request.method == "GET" and path in PUBLIC_PATHS:
        return await call_next(request)
    if (
        request.method == "GET"
        and not path.startswith("/api/")
        and (path == "/" or "text/html" in request.headers.get("accept", ""))
    ):
        return _login_page(next_path=path)
    headers = {"WWW-Authenticate": 'Basic realm="River Air"'}
    if path.startswith("/api/"):
        return Response('{"detail": "Sign in"}', status_code=401, media_type="application/json", headers=headers)
    return Response(status_code=401, headers=headers)


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.api_route("/presenter", methods=["GET", "HEAD"])  # HEAD: the board shows its link when the page exists
def presenter(request: Request):
    """Presenter setup for the always-on demo: the RTCE key and copy-ready commands, from this deployment's own
    settings, so the page is always current and goes away with the deployment. Served only behind the board's
    password (APP_PASSWORD): a local board without one has no page, since its presenter has the checkout."""
    if not os.environ.get("APP_PASSWORD"):
        raise HTTPException(status_code=404, detail="Not found")
    deployment._load_rtce()
    infra = deployment._infra
    key, secret = deployment._rtce_key, deployment._rtce_secret
    values = {
        "ENV_ID": infra["env_id"],
        "CLUSTER_ID": infra["cluster_id"],
        "REGION": infra["region"],
        "RTCE_KEY": key,
        "RTCE_SECRET": secret,
        "MCP_URL": rtce._mcp_url(infra) if infra.get("org_id") else "(redeploy to show the MCP URL)",
        "TOKEN": base64.b64encode(f"{key}:{secret}".encode()).decode(),
        "LIGHTNING_URL": deployment.lightning_url,
    }
    page = (STATIC / "presenter.html").read_text(encoding="utf-8")
    for name, value in values.items():
        page = page.replace("{{" + name + "}}", html.escape(value, quote=True))
    return Response(page, media_type="text/html", headers={"Cache-Control": "no-store"})


app.mount("/static", StaticFiles(directory=STATIC), name="static")


def load_settings_secret() -> None:
    """Put each key of the settings secret in the environment, keeping any already set. Never logs a value."""
    arn = os.environ.get(SETTINGS_SECRET_ARN)
    if not arn:
        return
    import boto3

    secret = boto3.client("secretsmanager").get_secret_value(SecretId=arn)["SecretString"]
    for key, value in json.loads(secret).items():
        os.environ.setdefault(key, str(value))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="uv run airport-app")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)
    if os.environ.get(SETTINGS_SECRET_ARN):
        # Always-on on AWS: the settings come from the secret, and there's no checkout or Terraform state to check.
        load_settings_secret()
    elif not os.environ.get("STREAMHOUSE_ENVIRONMENT_ID"):
        ws = workshop_checks.require_deployment("uv run airport-app")
        if not workshop_checks.ensure_lightning(ws, workshop_checks.LIGHTNING_TOPICS, "The dashboard reads them."):
            sys.exit(1)
    ensure_port_free(args.host, args.port, "airport-app")
    import uvicorn

    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
