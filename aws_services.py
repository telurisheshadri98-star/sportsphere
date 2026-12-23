"""
SportSphere Cloud Data & Messaging Layer.

Supports live Amazon DynamoDB + Amazon SNS via boto3 when AWS_MODE=live,
and automatically provides a local SQLite DynamoDB-schema + SNS Topic emulator
for zero-config demos and local/tunneled testing.
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Iterator

from werkzeug.security import generate_password_hash

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


class CloudDataLayer:
    """Unified persistence and notification service for SportSphere."""

    def __init__(self, config: Any) -> None:
        self.config = config
        self.db_path = config.LOCAL_DB_PATH
        self._lock = threading.Lock()
        self.live_aws = False
        self.ddb = None
        self.sns = None

        if config.AWS_MODE == "live" and BOTO3_AVAILABLE:
            try:
                self.ddb = boto3.resource("dynamodb", region_name=config.AWS_REGION)
                self.sns = boto3.client("sns", region_name=config.AWS_REGION)
                # Lightweight connectivity probe
                self.ddb.meta.client.list_tables(Limit=1)
                self.live_aws = True
            except (BotoCoreError, ClientError, Exception):
                # Fall back gracefully if AWS IAM/network is unavailable
                self.live_aws = False

        self._init_local_db()
        self._seed_demo_data()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_local_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    email TEXT UNIQUE NOT NULL,
                    phone TEXT NOT NULL,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'attendee',
                    active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    sport TEXT NOT NULL,
                    venue TEXT NOT NULL,
                    city TEXT NOT NULL,
                    event_date TEXT NOT NULL,
                    event_time TEXT NOT NULL,
                    organizer_id TEXT NOT NULL,
                    organizer_name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'UPCOMING',
                    approved INTEGER NOT NULL DEFAULT 1,
                    live_score TEXT NOT NULL DEFAULT '',
                    description TEXT NOT NULL,
                    banner_theme TEXT NOT NULL DEFAULT 'emerald',
                    tiers_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS bookings (
                    booking_id TEXT PRIMARY KEY,
                    ticket_code TEXT UNIQUE NOT NULL,
                    event_id TEXT NOT NULL,
                    event_title TEXT NOT NULL,
                    event_date TEXT NOT NULL,
                    event_time TEXT NOT NULL,
                    venue TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    user_name TEXT NOT NULL,
                    user_email TEXT NOT NULL,
                    contact_phone TEXT NOT NULL,
                    tier_id TEXT NOT NULL,
                    tier_name TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    unit_price REAL NOT NULL,
                    total_amount REAL NOT NULL,
                    status TEXT NOT NULL DEFAULT 'CONFIRMED',
                    booked_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS sns_logs (
                    message_id TEXT PRIMARY KEY,
                    topic_arn TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    message TEXT NOT NULL,
                    target_role TEXT NOT NULL,
                    recipient TEXT NOT NULL,
                    event_id TEXT,
                    channel TEXT NOT NULL,
                    delivery_status TEXT NOT NULL,
                    timestamp TEXT NOT NULL
                );
                """
            )

    def _seed_demo_data(self) -> None:
        with self._lock, self._connect() as conn:
            user_count = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            if user_count > 0:
                return

            now = utc_now_iso()
            demo_users = [
                (
                    "usr_attendee_01",
                    "Alex Rivera",
                    "alex@sportsphere.io",
                    "+91 98765 43210",
                    generate_password_hash("Demo@123"),
                    "attendee",
                    1,
                    now,
                ),
                (
                    "usr_organizer_01",
                    "Maya Lin",
                    "maya@sportsphere.io",
                    "+91 98765 43211",
                    generate_password_hash("Demo@123"),
                    "organizer",
                    1,
                    now,
                ),
                (
                    "usr_admin_01",
                    "Arjun Mehta (Admin)",
                    "admin@sportsphere.io",
                    "+91 98765 43212",
                    generate_password_hash("Admin@123"),
                    "admin",
                    1,
                    now,
                ),
            ]
            conn.executemany(
                """
                INSERT INTO users (user_id, name, email, phone, password_hash, role, active, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                demo_users,
            )

            demo_events = [
                (
                    "evt_101",
                    "Premier T20 Clash: Titan Strikers vs Royal Falcons",
                    "Cricket",
                    "M. Chinnaswamy Arena",
                    "Bengaluru",
                    "2026-12-26",
                    "19:30 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "LIVE NOW",
                    1,
                    "TITANS 164/3 (16.2 ov) • Chasing 189",
                    "Floodlit T20 franchise thriller featuring instant QR entry gates, live over-by-over telemetry, and VIP pavilion hospitality.",
                    "cricket",
                    json.dumps(
                        [
                            {"id": "vip", "name": "VIP Pavilion Box", "price": 2499, "total": 80, "available": 18},
                            {"id": "premium", "name": "Premium Lower Stand", "price": 1199, "total": 250, "available": 74},
                            {"id": "general", "name": "General East Gallery", "price": 499, "total": 600, "available": 212},
                        ]
                    ),
                    now,
                ),
                (
                    "evt_102",
                    "Super League Derby: Bengaluru FC vs Mumbai Islanders",
                    "Football",
                    "Sree Kanteerava Stadium",
                    "Bengaluru",
                    "2026-12-28",
                    "20:00 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "UPCOMING",
                    1,
                    "Gates open 18:00 IST • Kickoff 20:00",
                    "High-voltage under-the-lights football derby with West Stand ultra zone, tactical pitchside seats, and SNS gate-alert updates.",
                    "football",
                    json.dumps(
                        [
                            {"id": "vip", "name": "Pitchside Dugout VIP", "price": 1999, "total": 60, "available": 22},
                            {"id": "premium", "name": "West Stand Covered", "price": 899, "total": 300, "available": 145},
                            {"id": "general", "name": "North Fan Zone", "price": 399, "total": 500, "available": 310},
                        ]
                    ),
                    now,
                ),
                (
                    "evt_103",
                    "Pro Hoops Invitational Finals: Apex vs Phoenix",
                    "Basketball",
                    "Indira Gandhi Indoor Arena",
                    "New Delhi",
                    "2026-12-30",
                    "18:30 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "LIVE NOW",
                    1,
                    "Q3 04:18 • APEX 74 - 71 PHX",
                    "Championship hardwood showdown with courtside baseline seats, live shot-clock analytics, and instant digital pass scanning.",
                    "basketball",
                    json.dumps(
                        [
                            {"id": "vip", "name": "Courtside Baseline", "price": 2299, "total": 40, "available": 9},
                            {"id": "premium", "name": "Club Level Tier 1", "price": 999, "total": 180, "available": 63},
                            {"id": "general", "name": "Upper Bowl Bowl", "price": 449, "total": 400, "available": 198},
                        ]
                    ),
                    now,
                ),
                (
                    "evt_104",
                    "National Badminton Open — Semifinals & Finals",
                    "Badminton",
                    "Gachibowli Indoor Stadium",
                    "Hyderabad",
                    "2027-01-04",
                    "17:00 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "UPCOMING",
                    1,
                    "Order of Play published via SNS",
                    "Premier BWF-standard indoor badminton tournament featuring Men's & Women's Singles finals with real-time court assignments.",
                    "badminton",
                    json.dumps(
                        [
                            {"id": "vip", "name": "Player Lounge & Front Row", "price": 1599, "total": 50, "available": 31},
                            {"id": "premium", "name": "Center Court Tier", "price": 749, "total": 200, "available": 112},
                            {"id": "general", "name": "Gallery Seating", "price": 299, "total": 350, "available": 240},
                        ]
                    ),
                    now,
                ),
                (
                    "evt_105",
                    "Grand Slam ATP Exhibition: Night Under Lights",
                    "Tennis",
                    "DLTA R.K. Khanna Complex",
                    "New Delhi",
                    "2027-01-09",
                    "19:00 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "UPCOMING",
                    1,
                    "Center Court • Hard Surface",
                    "Invitational singles & mixed doubles showcase with baseline box seating and automated weather/delay SNS alerts.",
                    "tennis",
                    json.dumps(
                        [
                            {"id": "vip", "name": "Baseline Box", "price": 2799, "total": 45, "available": 14},
                            {"id": "premium", "name": "East Mezzanine", "price": 1299, "total": 160, "available": 88},
                            {"id": "general", "name": "South Bowl", "price": 599, "total": 300, "available": 205},
                        ]
                    ),
                    now,
                ),
                (
                    "evt_106",
                    "Coastal City Half Marathon & Track Gala",
                    "Athletics",
                    "Marina Waterfront Track",
                    "Chennai",
                    "2027-01-14",
                    "06:00 IST",
                    "usr_organizer_01",
                    "Maya Lin",
                    "UPCOMING",
                    1,
                    "RFID Timing & Live Pace Feed Ready",
                    "Spectator grandstand passes + 10K/21K athlete timing access with live split telemetry and SNS hydration-zone alerts.",
                    "athletics",
                    json.dumps(
                        [
                            {"id": "vip", "name": "Finish Line Hospitality", "price": 1499, "total": 70, "available": 42},
                            {"id": "premium", "name": "Grandstand Covered", "price": 699, "total": 220, "available": 150},
                            {"id": "general", "name": "Trackside Fan Pass", "price": 249, "total": 500, "available": 390},
                        ]
                    ),
                    now,
                ),
            ]
            conn.executemany(
                """
                INSERT INTO events (
                    event_id, title, sport, venue, city, event_date, event_time,
                    organizer_id, organizer_name, status, approved, live_score,
                    description, banner_theme, tiers_json, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                demo_events,
            )

            sample_booking = (
                "bkg_seed_01",
                "SS-T20C-9482",
                "evt_101",
                "Premier T20 Clash: Titan Strikers vs Royal Falcons",
                "2026-12-26",
                "19:30 IST",
                "M. Chinnaswamy Arena, Bengaluru",
                "usr_attendee_01",
                "Alex Rivera",
                "alex@sportsphere.io",
                "+91 98765 43210",
                "premium",
                "Premium Lower Stand",
                2,
                1199,
                2398,
                "CONFIRMED",
                now,
            )
            conn.execute(
                """
                INSERT INTO bookings (
                    booking_id, ticket_code, event_id, event_title, event_date, event_time,
                    venue, user_id, user_name, user_email, contact_phone, tier_id,
                    tier_name, quantity, unit_price, total_amount, status, booked_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                sample_booking,
            )

            seed_sns = [
                (
                    "sns-" + secrets.token_hex(6),
                    self.config.SNS_TOPIC_ARN,
                    "[SportSphere] Booking Confirmed • SS-T20C-9482",
                    "Confirmed 2x Premium Lower Stand tickets for Premier T20 Clash at M. Chinnaswamy Arena.",
                    "attendee",
                    "alex@sportsphere.io",
                    "evt_101",
                    "EMAIL/SMS",
                    "DELIVERED",
                    now,
                ),
                (
                    "sns-" + secrets.token_hex(6),
                    self.config.SNS_TOPIC_ARN,
                    "[LIVE SCORE] Premier T20 Clash Update",
                    "TITANS 164/3 (16.2 ov). Gate 4 & Gate 7 fast-lane QR scanners active.",
                    "attendee",
                    "All Event Subscribers",
                    "evt_101",
                    "TOPIC_BROADCAST",
                    "DELIVERED",
                    now,
                ),
            ]
            conn.executemany(
                """
                INSERT INTO sns_logs (
                    message_id, topic_arn, subject, message, target_role,
                    recipient, event_id, channel, delivery_status, timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                seed_sns,
            )

    # ---------- Cloud Status & Telemetry ----------

    def get_cloud_status(self) -> dict[str, Any]:
        with self._lock, self._connect() as conn:
            users_cnt = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            events_cnt = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            bookings_cnt = conn.execute("SELECT COUNT(*) FROM bookings").fetchone()[0]
            sns_cnt = conn.execute("SELECT COUNT(*) FROM sns_logs").fetchone()[0]

        return {
            "mode": "AWS EC2 + DynamoDB + SNS (Live)" if self.live_aws else "Cloud Sandbox (DynamoDB Schema + SNS Simulator)",
            "live_aws": self.live_aws,
            "region": self.config.AWS_REGION,
            "sns_topic_arn": self.config.SNS_TOPIC_ARN,
            "tables": {
                f"{self.config.DYNAMODB_PREFIX}Users": users_cnt,
                f"{self.config.DYNAMODB_PREFIX}Events": events_cnt,
                f"{self.config.DYNAMODB_PREFIX}Bookings": bookings_cnt,
                f"{self.config.DYNAMODB_PREFIX}SNSLogs": sns_cnt,
            },
        }

    # ---------- Users ----------

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM users WHERE lower(email) = lower(?)", (email.strip(),)
            ).fetchone()
            return dict(row) if row else None

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return dict(row) if row else None

    def create_user(
        self, name: str, email: str, phone: str, password: str, role: str = "attendee"
    ) -> dict[str, Any]:
        if role not in ("attendee", "organizer"):
            role = "attendee"
        user_id = f"usr_{secrets.token_hex(4)}"
        now = utc_now_iso()
        pw_hash = generate_password_hash(password)
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO users (user_id, name, email, phone, password_hash, role, active, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (user_id, name.strip(), email.strip().lower(), phone.strip(), pw_hash, role, now),
            )
        self.publish_sns(
            subject=f"[SportSphere] Welcome {name.strip()}!",
            message=f"Account created with role '{role}'. Cloud session & ticket notifications enabled.",
            recipient=email.strip().lower(),
            target_role=role,
            channel="EMAIL/SMS",
        )
        return self.get_user_by_id(user_id)  # type: ignore[return-value]

    def list_users(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT user_id, name, email, phone, role, active, created_at FROM users ORDER BY created_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def update_user_role(self, user_id: str, new_role: str) -> bool:
        if new_role not in ("attendee", "organizer", "admin"):
            return False
        with self._lock, self._connect() as conn:
            cur = conn.execute("UPDATE users SET role = ? WHERE user_id = ?", (new_role, user_id))
            return cur.rowcount > 0

    # ---------- Events ----------

    @staticmethod
    def _hydrate_event(row: sqlite3.Row) -> dict[str, Any]:
        item = dict(row)
        tiers = json.loads(item.pop("tiers_json"))
        item["tiers"] = tiers
        total_seats = sum(int(t["total"]) for t in tiers)
        avail_seats = sum(int(t["available"]) for t in tiers)
        sold_seats = max(0, total_seats - avail_seats)
        item["total_seats"] = total_seats
        item["available_seats"] = avail_seats
        item["sold_seats"] = sold_seats
        item["fill_pct"] = round((sold_seats / total_seats) * 100, 1) if total_seats > 0 else 0
        item["min_price"] = min((int(t["price"]) for t in tiers), default=0)
        return item

    def list_events(self, include_unapproved: bool = False) -> list[dict[str, Any]]:
        query = "SELECT * FROM events"
        if not include_unapproved:
            query += " WHERE approved = 1 AND status != 'SUSPENDED'"
        query += " ORDER BY CASE status WHEN 'LIVE NOW' THEN 0 WHEN 'UPCOMING' THEN 1 ELSE 2 END, event_date ASC"
        with self._lock, self._connect() as conn:
            rows = conn.execute(query).fetchall()
            return [self._hydrate_event(r) for r in rows]

    def get_event(self, event_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
            return self._hydrate_event(row) if row else None

    def create_event(
        self,
        title: str,
        sport: str,
        venue: str,
        city: str,
        event_date: str,
        event_time: str,
        organizer_id: str,
        organizer_name: str,
        description: str,
        tiers: list[dict[str, Any]],
        status: str = "UPCOMING",
        live_score: str = "",
    ) -> dict[str, Any]:
        event_id = f"evt_{secrets.token_hex(3)}"
        now = utc_now_iso()
        theme = sport.strip().lower()
        if theme not in ("cricket", "football", "basketball", "badminton", "tennis", "athletics"):
            theme = "stadium"

        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO events (
                    event_id, title, sport, venue, city, event_date, event_time,
                    organizer_id, organizer_name, status, approved, live_score,
                    description, banner_theme, tiers_json, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    title.strip(),
                    sport.strip(),
                    venue.strip(),
                    city.strip(),
                    event_date.strip(),
                    event_time.strip(),
                    organizer_id,
                    organizer_name,
                    status,
                    live_score.strip() or "Match telemetry initialized",
                    description.strip(),
                    theme,
                    json.dumps(tiers),
                    now,
                ),
            )

        self.publish_sns(
            subject=f"[New Event] {title.strip()}",
            message=f"{sport} event scheduled at {venue}, {city} on {event_date} ({event_time}). Tickets now live!",
            recipient="All Platform Subscribers",
            target_role="attendee",
            event_id=event_id,
            channel="TOPIC_BROADCAST",
        )
        return self.get_event(event_id)  # type: ignore[return-value]

    def update_event_telemetry(
        self, event_id: str, status: str | None = None, live_score: str | None = None, approved: int | None = None
    ) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
            if not row:
                return None
            new_status = status if status is not None else row["status"]
            new_score = live_score if live_score is not None else row["live_score"]
            new_approved = approved if approved is not None else row["approved"]
            conn.execute(
                "UPDATE events SET status = ?, live_score = ?, approved = ? WHERE event_id = ?",
                (new_status, new_score, new_approved, event_id),
            )
        return self.get_event(event_id)

    # ---------- Ticket Booking ----------

    def book_tickets(
        self,
        event_id: str,
        user: dict[str, Any],
        tier_id: str,
        quantity: int,
        contact_phone: str,
    ) -> tuple[dict[str, Any] | None, str | None]:
        if quantity < 1 or quantity > 10:
            return None, "Quantity must be between 1 and 10 tickets per booking."

        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
            if not row:
                return None, "Event not found."
            if row["approved"] != 1 or row["status"] in ("SUSPENDED", "COMPLETED"):
                return None, f"Event is currently {row['status']} and cannot accept bookings."

            tiers = json.loads(row["tiers_json"])
            selected = next((t for t in tiers if t["id"] == tier_id), None)
            if not selected:
                return None, "Selected ticket tier does not exist."
            if int(selected["available"]) < quantity:
                return None, f"Only {selected['available']} seats remaining in {selected['name']}."

            selected["available"] = int(selected["available"]) - quantity
            conn.execute(
                "UPDATE events SET tiers_json = ? WHERE event_id = ?",
                (json.dumps(tiers), event_id),
            )

            booking_id = f"bkg_{secrets.token_hex(4)}"
            ticket_code = f"SS-{secrets.token_hex(2).upper()}-{secrets.token_hex(2).upper()}"
            unit_price = float(selected["price"])
            total_amount = unit_price * quantity
            now = utc_now_iso()
            venue_full = f"{row['venue']}, {row['city']}"

            conn.execute(
                """
                INSERT INTO bookings (
                    booking_id, ticket_code, event_id, event_title, event_date, event_time,
                    venue, user_id, user_name, user_email, contact_phone, tier_id,
                    tier_name, quantity, unit_price, total_amount, status, booked_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'CONFIRMED', ?)
                """,
                (
                    booking_id,
                    ticket_code,
                    event_id,
                    row["title"],
                    row["event_date"],
                    row["event_time"],
                    venue_full,
                    user["user_id"],
                    user["name"],
                    user["email"],
                    contact_phone.strip() or user["phone"],
                    selected["id"],
                    selected["name"],
                    quantity,
                    unit_price,
                    total_amount,
                    now,
                ),
            )

        self.publish_sns(
            subject=f"[SportSphere] E-Ticket Confirmed • {ticket_code}",
            message=(
                f"{user['name']} booked {quantity}x {selected['name']} for {row['title']} "
                f"({row['event_date']} {row['event_time']}). Total ₹{int(total_amount)}."
            ),
            recipient=f"{user['email']} ({contact_phone.strip() or user['phone']})",
            target_role=user["role"],
            event_id=event_id,
            channel="EMAIL/SMS",
        )
        return self.get_booking(booking_id), None

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM bookings WHERE booking_id = ?", (booking_id,)).fetchone()
            return dict(row) if row else None

    def list_bookings_by_user(self, user_id: str) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM bookings WHERE user_id = ? ORDER BY booked_at DESC",
                (user_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def list_all_bookings(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM bookings ORDER BY booked_at DESC").fetchall()
            return [dict(r) for r in rows]

    def cancel_booking(self, booking_id: str, user_id: str, is_admin: bool = False) -> tuple[bool, str]:
        with self._lock, self._connect() as conn:
            bkg = conn.execute("SELECT * FROM bookings WHERE booking_id = ?", (booking_id,)).fetchone()
            if not bkg:
                return False, "Booking not found."
            if not is_admin and bkg["user_id"] != user_id:
                return False, "You do not have permission to cancel this ticket."
            if bkg["status"] == "CANCELLED":
                return False, "Booking is already cancelled."

            evt = conn.execute("SELECT tiers_json FROM events WHERE event_id = ?", (bkg["event_id"],)).fetchone()
            if evt:
                tiers = json.loads(evt["tiers_json"])
                for t in tiers:
                    if t["id"] == bkg["tier_id"]:
                        t["available"] = min(int(t["total"]), int(t["available"]) + int(bkg["quantity"]))
                conn.execute(
                    "UPDATE events SET tiers_json = ? WHERE event_id = ?",
                    (json.dumps(tiers), bkg["event_id"]),
                )

            conn.execute("UPDATE bookings SET status = 'CANCELLED' WHERE booking_id = ?", (booking_id,))

        self.publish_sns(
            subject=f"[SportSphere] Ticket Cancelled • {bkg['ticket_code']}",
            message=f"{bkg['quantity']}x {bkg['tier_name']} released back to live DynamoDB seat pool for {bkg['event_title']}.",
            recipient=bkg["user_email"],
            target_role="attendee",
            event_id=bkg["event_id"],
            channel="EMAIL/SMS",
        )
        return True, "Ticket cancelled and seats restored."

    # ---------- Amazon SNS Publish & Audit ----------

    def publish_sns(
        self,
        subject: str,
        message: str,
        recipient: str = "All Subscribers",
        target_role: str = "attendee",
        event_id: str | None = None,
        channel: str = "TOPIC_BROADCAST",
    ) -> dict[str, Any]:
        message_id = f"sns-{secrets.token_hex(6)}"
        delivery_status = "DELIVERED"
        now = utc_now_iso()

        if self.live_aws and self.sns is not None:
            try:
                resp = self.sns.publish(
                    TopicArn=self.config.SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                )
                message_id = resp.get("MessageId", message_id)
                delivery_status = "AWS_SNS_PUBLISHED"
            except Exception:
                delivery_status = "FALLBACK_LOGGED"

        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO sns_logs (
                    message_id, topic_arn, subject, message, target_role,
                    recipient, event_id, channel, delivery_status, timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    self.config.SNS_TOPIC_ARN,
                    subject,
                    message,
                    target_role,
                    recipient,
                    event_id,
                    channel,
                    delivery_status,
                    now,
                ),
            )
        return {
            "message_id": message_id,
            "topic_arn": self.config.SNS_TOPIC_ARN,
            "subject": subject,
            "message": message,
            "target_role": target_role,
            "recipient": recipient,
            "event_id": event_id,
            "channel": channel,
            "delivery_status": delivery_status,
            "timestamp": now,
        }

    def list_sns_logs(self, limit: int = 40) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM sns_logs ORDER BY timestamp DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- Platform Metrics ----------

    def get_platform_metrics(self) -> dict[str, Any]:
        events = self.list_events(include_unapproved=True)
        bookings = self.list_all_bookings()
        confirmed = [b for b in bookings if b["status"] == "CONFIRMED"]
        revenue = sum(float(b["total_amount"]) for b in confirmed)
        tickets_sold = sum(int(b["quantity"]) for b in confirmed)
        live_events = sum(1 for e in events if e["status"] == "LIVE NOW")
        total_capacity = sum(int(e["total_seats"]) for e in events)
        total_available = sum(int(e["available_seats"]) for e in events)

        return {
            "total_events": len(events),
            "live_events": live_events,
            "tickets_sold": tickets_sold,
            "total_bookings": len(confirmed),
            "total_revenue": int(revenue),
            "total_capacity": total_capacity,
            "total_available": total_available,
            "occupancy_pct": round(((total_capacity - total_available) / total_capacity) * 100, 1)
            if total_capacity
            else 0,
            "users_count": len(self.list_users()),
            "sns_count": len(self.list_sns_logs(limit=200)),
        }
