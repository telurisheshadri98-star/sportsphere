"""
SportSphere: Cloud-Based Sports Event Management and Ticketing Platform.

Single-file Flask backend integrating:
- Amazon DynamoDB (via Boto3 default credential chain / EC2 IAM Instance Profile)
- Amazon SNS (real-time notifications for bookings, cancellations, scores & broadcasts)
- Persistent Local Demo Mode stored in instance/demo_data.json when AWS resources
  are unavailable or STORAGE_MODE=local.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import tempfile
import threading
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from typing import Any, Callable

from flask import (
    Flask,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False

    class BotoCoreError(Exception):
        pass

    class ClientError(Exception):
        pass

    class NoCredentialsError(Exception):
        pass


# ---------------------------------------------------------------------------
# Configuration (non-secret environment variables only)
# ---------------------------------------------------------------------------

BASE_DIR = os.path.abspath(os.path.dirname(__file__))
INSTANCE_DIR = os.path.join(BASE_DIR, "instance")
os.makedirs(INSTANCE_DIR, exist_ok=True)


def _load_or_create_secret_key() -> str:
    env_key = os.environ.get("SPORTSPHERE_SECRET_KEY")
    if env_key:
        return env_key
    secret_path = os.path.join(INSTANCE_DIR, "secret.key")
    if os.path.exists(secret_path):
        with open(secret_path, "r", encoding="utf-8") as fh:
            existing = fh.read().strip()
            if existing:
                return existing
    generated = secrets.token_hex(32)
    with open(secret_path, "w", encoding="utf-8") as fh:
        fh.write(generated)
    return generated


class Config:
    APP_NAME = "SportSphere"
    SECRET_KEY = _load_or_create_secret_key()

    # Set STORAGE_MODE=aws (or AWS_MODE=live) on AWS EC2 with an IAM Instance Profile
    STORAGE_MODE = (
        os.environ.get("STORAGE_MODE")
        or ("aws" if os.environ.get("AWS_MODE", "").lower() == "live" else "local")
    ).lower()
    AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")

    DYNAMODB_USERS_TABLE = os.environ.get("DYNAMODB_USERS_TABLE", "SportSphere_Users")
    DYNAMODB_EVENTS_TABLE = os.environ.get("DYNAMODB_EVENTS_TABLE", "SportSphere_Events")
    DYNAMODB_BOOKINGS_TABLE = os.environ.get("DYNAMODB_BOOKINGS_TABLE", "SportSphere_Bookings")
    DYNAMODB_SNS_LOGS_TABLE = os.environ.get("DYNAMODB_SNS_LOGS_TABLE", "SportSphere_SNSLogs")

    SNS_TOPIC_ARN = os.environ.get(
        "SNS_TOPIC_ARN",
        "arn:aws:sns:ap-south-1:123456789012:SportSphere-Event-Alerts",
    )
    DEMO_DATA_PATH = os.environ.get(
        "DEMO_DATA_PATH", os.path.join(INSTANCE_DIR, "demo_data.json")
    )
    HOST = os.environ.get("HOST", "0.0.0.0")
    PORT = int(os.environ.get("PORT", 5000))


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _to_dynamo(value: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB serialization."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamo(v) for v in value]
    return value


def _from_dynamo(value: Any) -> Any:
    """Recursively convert DynamoDB Decimals back to int or float."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: _from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_dynamo(v) for v in value]
    return value


# ---------------------------------------------------------------------------
# Unified Cloud Data Layer (Amazon DynamoDB + SNS / Local JSON Demo Store)
# ---------------------------------------------------------------------------


class SportSphereStore:
    """Handles persistence and notifications in AWS mode or Local Demo mode."""

    def __init__(self, cfg: type[Config]) -> None:
        self.cfg = cfg
        self.demo_path = cfg.DEMO_DATA_PATH
        self._lock = threading.RLock()
        self.live_aws = False
        self.aws_error: str | None = None
        self.ddb = None
        self.sns = None
        self.tables: dict[str, Any] = {}

        if cfg.STORAGE_MODE == "aws" and BOTO3_AVAILABLE:
            try:
                # Uses Boto3 default credential provider chain (EC2 IAM instance profile)
                self.ddb = boto3.resource("dynamodb", region_name=cfg.AWS_REGION)
                self.sns = boto3.client("sns", region_name=cfg.AWS_REGION)
                self.tables = {
                    "users": self.ddb.Table(cfg.DYNAMODB_USERS_TABLE),
                    "events": self.ddb.Table(cfg.DYNAMODB_EVENTS_TABLE),
                    "bookings": self.ddb.Table(cfg.DYNAMODB_BOOKINGS_TABLE),
                    "sns_logs": self.ddb.Table(cfg.DYNAMODB_SNS_LOGS_TABLE),
                }
                # Verify table accessibility via IAM credentials
                self.tables["events"].load()
                self.live_aws = True
                self._seed_aws_if_empty()
            except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
                self.live_aws = False
                self.aws_error = str(exc)

        if not self.live_aws:
            self._ensure_local_store()

    # ---------- Seed Data Builder ----------

    def _build_seed_payload(self) -> dict[str, Any]:
        now = utc_now_iso()
        users = [
            {
                "user_id": "usr_attendee_01",
                "name": "Alex Rivera",
                "email": "alex@sportsphere.io",
                "phone": "+91 98765 43210",
                "password_hash": generate_password_hash("Demo@123"),
                "role": "attendee",
                "active": True,
                "created_at": now,
            },
            {
                "user_id": "usr_organizer_01",
                "name": "Maya Lin",
                "email": "maya@sportsphere.io",
                "phone": "+91 98765 43211",
                "password_hash": generate_password_hash("Demo@123"),
                "role": "organizer",
                "active": True,
                "created_at": now,
            },
            {
                "user_id": "usr_admin_01",
                "name": "Arjun Mehta (Admin)",
                "email": "admin@sportsphere.io",
                "phone": "+91 98765 43212",
                "password_hash": generate_password_hash("Admin@123"),
                "role": "admin",
                "active": True,
                "created_at": now,
            },
        ]

        events = [
            {
                "event_id": "evt_101",
                "title": "Premier T20 Clash: Titan Strikers vs Royal Falcons",
                "sport": "Cricket",
                "venue": "M. Chinnaswamy Arena",
                "city": "Bengaluru",
                "event_date": "2026-12-26",
                "event_time": "19:30 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "LIVE NOW",
                "approved": True,
                "live_score": "TITANS 164/3 (16.2 ov) • Chasing 189",
                "description": "Floodlit T20 franchise thriller featuring instant QR entry gates, live over-by-over telemetry, and VIP pavilion hospitality.",
                "tiers": [
                    {"id": "vip", "name": "VIP Pavilion Box", "price": 2499, "total": 80, "available": 18},
                    {"id": "premium", "name": "Premium Lower Stand", "price": 1199, "total": 250, "available": 74},
                    {"id": "general", "name": "General East Gallery", "price": 499, "total": 600, "available": 212},
                ],
                "created_at": now,
            },
            {
                "event_id": "evt_102",
                "title": "Super League Derby: Bengaluru FC vs Mumbai Islanders",
                "sport": "Football",
                "venue": "Sree Kanteerava Stadium",
                "city": "Bengaluru",
                "event_date": "2026-12-28",
                "event_time": "20:00 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "UPCOMING",
                "approved": True,
                "live_score": "Gates open 18:00 IST • Kickoff 20:00",
                "description": "High-voltage under-the-lights football derby with West Stand ultra zone, pitchside dugout seats, and SNS gate alerts.",
                "tiers": [
                    {"id": "vip", "name": "Pitchside Dugout VIP", "price": 1999, "total": 60, "available": 22},
                    {"id": "premium", "name": "West Stand Covered", "price": 899, "total": 300, "available": 145},
                    {"id": "general", "name": "North Fan Zone", "price": 399, "total": 500, "available": 310},
                ],
                "created_at": now,
            },
            {
                "event_id": "evt_103",
                "title": "Pro Hoops Invitational Finals: Apex vs Phoenix",
                "sport": "Basketball",
                "venue": "Indira Gandhi Indoor Arena",
                "city": "New Delhi",
                "event_date": "2026-12-30",
                "event_time": "18:30 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "LIVE NOW",
                "approved": True,
                "live_score": "Q3 04:18 • APEX 74 - 71 PHX",
                "description": "Championship hardwood showdown with courtside baseline seats, live shot-clock telemetry, and digital pass scanning.",
                "tiers": [
                    {"id": "vip", "name": "Courtside Baseline", "price": 2299, "total": 40, "available": 9},
                    {"id": "premium", "name": "Club Level Tier 1", "price": 999, "total": 180, "available": 63},
                    {"id": "general", "name": "Upper Bowl", "price": 449, "total": 400, "available": 198},
                ],
                "created_at": now,
            },
            {
                "event_id": "evt_104",
                "title": "National Badminton Open — Semifinals & Finals",
                "sport": "Badminton",
                "venue": "Gachibowli Indoor Stadium",
                "city": "Hyderabad",
                "event_date": "2027-01-04",
                "event_time": "17:00 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "UPCOMING",
                "approved": True,
                "live_score": "Order of Play published via SNS",
                "description": "BWF-standard indoor badminton tournament featuring Men's & Women's Singles finals with real-time court assignments.",
                "tiers": [
                    {"id": "vip", "name": "Player Lounge & Front Row", "price": 1599, "total": 50, "available": 31},
                    {"id": "premium", "name": "Center Court Tier", "price": 749, "total": 200, "available": 112},
                    {"id": "general", "name": "Gallery Seating", "price": 299, "total": 350, "available": 240},
                ],
                "created_at": now,
            },
            {
                "event_id": "evt_105",
                "title": "Grand Slam ATP Exhibition: Night Under Lights",
                "sport": "Tennis",
                "venue": "DLTA R.K. Khanna Complex",
                "city": "New Delhi",
                "event_date": "2027-01-09",
                "event_time": "19:00 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "UPCOMING",
                "approved": True,
                "live_score": "Center Court • Hard Surface",
                "description": "Invitational singles & mixed doubles showcase with baseline box seating and automated weather/delay SNS alerts.",
                "tiers": [
                    {"id": "vip", "name": "Baseline Box", "price": 2799, "total": 45, "available": 14},
                    {"id": "premium", "name": "East Mezzanine", "price": 1299, "total": 160, "available": 88},
                    {"id": "general", "name": "South Bowl", "price": 599, "total": 300, "available": 205},
                ],
                "created_at": now,
            },
            {
                "event_id": "evt_106",
                "title": "Coastal City Half Marathon & Track Gala",
                "sport": "Athletics",
                "venue": "Marina Waterfront Track",
                "city": "Chennai",
                "event_date": "2027-01-14",
                "event_time": "06:00 IST",
                "organizer_id": "usr_organizer_01",
                "organizer_name": "Maya Lin",
                "status": "UPCOMING",
                "approved": True,
                "live_score": "RFID Timing & Live Pace Feed Ready",
                "description": "Spectator grandstand passes + 10K/21K athlete timing access with live split telemetry and SNS hydration-zone alerts.",
                "tiers": [
                    {"id": "vip", "name": "Finish Line Hospitality", "price": 1499, "total": 70, "available": 42},
                    {"id": "premium", "name": "Grandstand Covered", "price": 699, "total": 220, "available": 150},
                    {"id": "general", "name": "Trackside Fan Pass", "price": 249, "total": 500, "available": 390},
                ],
                "created_at": now,
            },
        ]

        bookings = [
            {
                "booking_id": "bkg_seed_01",
                "ticket_code": "SS-T20C-9482",
                "event_id": "evt_101",
                "event_title": "Premier T20 Clash: Titan Strikers vs Royal Falcons",
                "event_date": "2026-12-26",
                "event_time": "19:30 IST",
                "venue": "M. Chinnaswamy Arena, Bengaluru",
                "user_id": "usr_attendee_01",
                "user_name": "Alex Rivera",
                "user_email": "alex@sportsphere.io",
                "contact_phone": "+91 98765 43210",
                "tier_id": "premium",
                "tier_name": "Premium Lower Stand",
                "quantity": 2,
                "unit_price": 1199,
                "total_amount": 2398,
                "status": "CONFIRMED",
                "booked_at": now,
            }
        ]

        sns_logs = [
            {
                "message_id": "sns-seed01a2b3",
                "topic_arn": self.cfg.SNS_TOPIC_ARN,
                "subject": "[SportSphere] Booking Confirmed • SS-T20C-9482",
                "message": "Confirmed 2x Premium Lower Stand tickets for Premier T20 Clash at M. Chinnaswamy Arena.",
                "target_role": "attendee",
                "recipient": "alex@sportsphere.io",
                "event_id": "evt_101",
                "channel": "EMAIL/SMS",
                "delivery_status": "SIMULATED_DELIVERED",
                "timestamp": now,
            },
            {
                "message_id": "sns-seed04c5d6",
                "topic_arn": self.cfg.SNS_TOPIC_ARN,
                "subject": "[LIVE SCORE] Premier T20 Clash Update",
                "message": "TITANS 164/3 (16.2 ov). Gate 4 & Gate 7 fast-lane QR scanners active.",
                "target_role": "attendee",
                "recipient": "All Event Subscribers",
                "event_id": "evt_101",
                "channel": "TOPIC_BROADCAST",
                "delivery_status": "SIMULATED_DELIVERED",
                "timestamp": now,
            },
        ]

        return {
            "users": users,
            "events": events,
            "bookings": bookings,
            "sns_logs": sns_logs,
        }

    # ---------- Local Persistent JSON Operations ----------

    def _ensure_local_store(self) -> None:
        with self._lock:
            os.makedirs(os.path.dirname(self.demo_path), exist_ok=True)
            if not os.path.exists(self.demo_path):
                self._write_local_data(self._build_seed_payload())
                return
            try:
                data = self._read_local_data()
                if not data.get("users") or not data.get("events"):
                    self._write_local_data(self._build_seed_payload())
            except Exception:
                self._write_local_data(self._build_seed_payload())

    def _read_local_data(self) -> dict[str, Any]:
        with self._lock:
            with open(self.demo_path, "r", encoding="utf-8") as fh:
                return json.load(fh)

    def _write_local_data(self, payload: dict[str, Any]) -> None:
        with self._lock:
            parent = os.path.dirname(self.demo_path)
            os.makedirs(parent, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(prefix="demo_", suffix=".json", dir=parent)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(payload, fh, indent=2)
                os.replace(tmp_path, self.demo_path)
            finally:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)

    # ---------- AWS DynamoDB Seed & Scan Helpers ----------

    def _seed_aws_if_empty(self) -> None:
        if not self.live_aws:
            return
        try:
            res = self.tables["events"].scan(Limit=1)
            if res.get("Items"):
                return
            seed = self._build_seed_payload()
            for u in seed["users"]:
                self.tables["users"].put_item(Item=_to_dynamo(u))
            for e in seed["events"]:
                self.tables["events"].put_item(Item=_to_dynamo(e))
            for b in seed["bookings"]:
                self.tables["bookings"].put_item(Item=_to_dynamo(b))
            for s in seed["sns_logs"]:
                self.tables["sns_logs"].put_item(Item=_to_dynamo(s))
        except Exception as exc:
            self.aws_error = str(exc)

    def _ddb_scan_all(self, table_key: str) -> list[dict[str, Any]]:
        table = self.tables[table_key]
        items: list[dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [_from_dynamo(i) for i in items]

    # ---------- Cloud Telemetry ----------

    def get_cloud_status(self) -> dict[str, Any]:
        if self.live_aws:
            users_cnt = len(self._ddb_scan_all("users"))
            events_cnt = len(self._ddb_scan_all("events"))
            bookings_cnt = len(self._ddb_scan_all("bookings"))
            sns_cnt = len(self._ddb_scan_all("sns_logs"))
            mode_label = "AWS EC2 + DynamoDB + SNS (Live)"
        else:
            data = self._read_local_data()
            users_cnt = len(data.get("users", []))
            events_cnt = len(data.get("events", []))
            bookings_cnt = len(data.get("bookings", []))
            sns_cnt = len(data.get("sns_logs", []))
            mode_label = "Local Demo Mode (instance/demo_data.json + SNS Simulator)"

        return {
            "mode": mode_label,
            "live_aws": self.live_aws,
            "region": self.cfg.AWS_REGION,
            "sns_topic_arn": self.cfg.SNS_TOPIC_ARN,
            "aws_error": self.aws_error,
            "tables": {
                self.cfg.DYNAMODB_USERS_TABLE: users_cnt,
                self.cfg.DYNAMODB_EVENTS_TABLE: events_cnt,
                self.cfg.DYNAMODB_BOOKINGS_TABLE: bookings_cnt,
                self.cfg.DYNAMODB_SNS_LOGS_TABLE: sns_cnt,
            },
        }

    # ---------- Users CRUD ----------

    def list_users(self) -> list[dict[str, Any]]:
        if self.live_aws:
            users = self._ddb_scan_all("users")
        else:
            users = list(self._read_local_data().get("users", []))
        safe = []
        for u in users:
            copy_u = {k: v for k, v in u.items() if k != "password_hash"}
            safe.append(copy_u)
        safe.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return safe

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        users = self._ddb_scan_all("users") if self.live_aws else self._read_local_data().get("users", [])
        return next((u for u in users if u.get("email", "").lower() == target), None)

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        if self.live_aws:
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return _from_dynamo(item) if item else None
        users = self._read_local_data().get("users", [])
        return next((u for u in users if u.get("user_id") == user_id), None)

    def create_user(
        self, name: str, email: str, phone: str, password: str, role: str = "attendee"
    ) -> dict[str, Any]:
        if role not in ("attendee", "organizer"):
            role = "attendee"
        new_user = {
            "user_id": f"usr_{secrets.token_hex(4)}",
            "name": name.strip(),
            "email": email.strip().lower(),
            "phone": phone.strip() or "+91 90000 00000",
            "password_hash": generate_password_hash(password),
            "role": role,
            "active": True,
            "created_at": utc_now_iso(),
        }
        if self.live_aws:
            self.tables["users"].put_item(Item=_to_dynamo(new_user))
        else:
            with self._lock:
                data = self._read_local_data()
                data["users"].append(new_user)
                self._write_local_data(data)

        self.publish_sns(
            subject=f"[SportSphere] Welcome {new_user['name']}!",
            message=f"Account created with role '{role}'. Cloud session & ticket alerts active.",
            recipient=new_user["email"],
            target_role=role,
            channel="EMAIL/SMS",
        )
        return new_user

    def update_user_role(self, user_id: str, new_role: str) -> bool:
        if new_role not in ("attendee", "organizer", "admin"):
            return False
        if self.live_aws:
            try:
                self.tables["users"].update_item(
                    Key={"user_id": user_id},
                    UpdateExpression="SET #r = :role",
                    ExpressionAttributeNames={"#r": "role"},
                    ExpressionAttributeValues={":role": new_role},
                    ConditionExpression="attribute_exists(user_id)",
                )
                return True
            except ClientError:
                return False
        with self._lock:
            data = self._read_local_data()
            for u in data["users"]:
                if u["user_id"] == user_id:
                    u["role"] = new_role
                    self._write_local_data(data)
                    return True
        return False

    # ---------- Events CRUD ----------

    @staticmethod
    def _hydrate_event(raw: dict[str, Any]) -> dict[str, Any]:
        evt = dict(raw)
        tiers = evt.get("tiers", [])
        total_seats = sum(int(t["total"]) for t in tiers)
        avail_seats = sum(int(t["available"]) for t in tiers)
        sold_seats = max(0, total_seats - avail_seats)
        evt["total_seats"] = total_seats
        evt["available_seats"] = avail_seats
        evt["sold_seats"] = sold_seats
        evt["fill_pct"] = round((sold_seats / total_seats) * 100, 1) if total_seats else 0
        evt["min_price"] = min((int(t["price"]) for t in tiers), default=0)
        return evt

    def list_events(self, include_unapproved: bool = False) -> list[dict[str, Any]]:
        raw_events = (
            self._ddb_scan_all("events")
            if self.live_aws
            else self._read_local_data().get("events", [])
        )
        filtered = []
        for e in raw_events:
            if not include_unapproved and (not e.get("approved", True) or e.get("status") == "SUSPENDED"):
                continue
            filtered.append(self._hydrate_event(e))
        priority = {"LIVE NOW": 0, "UPCOMING": 1, "COMPLETED": 2, "SUSPENDED": 3}
        filtered.sort(key=lambda x: (priority.get(x.get("status", "UPCOMING"), 9), x.get("event_date", "")))
        return filtered

    def get_event(self, event_id: str) -> dict[str, Any] | None:
        if self.live_aws:
            resp = self.tables["events"].get_item(Key={"event_id": event_id})
            item = resp.get("Item")
            return self._hydrate_event(_from_dynamo(item)) if item else None
        events = self._read_local_data().get("events", [])
        match = next((e for e in events if e.get("event_id") == event_id), None)
        return self._hydrate_event(match) if match else None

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
        evt = {
            "event_id": f"evt_{secrets.token_hex(3)}",
            "title": title.strip(),
            "sport": sport.strip(),
            "venue": venue.strip(),
            "city": city.strip(),
            "event_date": event_date.strip(),
            "event_time": event_time.strip() or "19:00 IST",
            "organizer_id": organizer_id,
            "organizer_name": organizer_name,
            "status": status if status in ("UPCOMING", "LIVE NOW", "COMPLETED") else "UPCOMING",
            "approved": True,
            "live_score": live_score.strip() or "Match telemetry initialized",
            "description": description.strip() or "Official SportSphere cloud-ticketed sporting fixture.",
            "tiers": tiers,
            "created_at": utc_now_iso(),
        }
        if self.live_aws:
            self.tables["events"].put_item(Item=_to_dynamo(evt))
        else:
            with self._lock:
                data = self._read_local_data()
                data["events"].append(evt)
                self._write_local_data(data)

        self.publish_sns(
            subject=f"[New Event] {evt['title']}",
            message=f"{evt['sport']} at {evt['venue']}, {evt['city']} on {evt['event_date']} ({evt['event_time']}). Tickets open!",
            recipient="All Platform Subscribers",
            target_role="attendee",
            event_id=evt["event_id"],
            channel="TOPIC_BROADCAST",
        )
        return self._hydrate_event(evt)

    def update_event(
        self,
        event_id: str,
        status: str | None = None,
        live_score: str | None = None,
        approved: bool | None = None,
        title: str | None = None,
        venue: str | None = None,
    ) -> dict[str, Any] | None:
        if self.live_aws:
            existing = self.get_event(event_id)
            if not existing:
                return None
            new_status = status if status is not None else existing["status"]
            new_score = live_score if live_score is not None else existing["live_score"]
            new_approved = approved if approved is not None else existing["approved"]
            new_title = title.strip() if title else existing["title"]
            new_venue = venue.strip() if venue else existing["venue"]
            self.tables["events"].update_item(
                Key={"event_id": event_id},
                UpdateExpression="SET #s = :s, live_score = :ls, approved = :ap, title = :t, venue = :v",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":s": new_status,
                    ":ls": new_score,
                    ":ap": new_approved,
                    ":t": new_title,
                    ":v": new_venue,
                },
            )
            return self.get_event(event_id)

        with self._lock:
            data = self._read_local_data()
            for e in data["events"]:
                if e["event_id"] == event_id:
                    if status is not None:
                        e["status"] = status
                    if live_score is not None:
                        e["live_score"] = live_score
                    if approved is not None:
                        e["approved"] = approved
                    if title:
                        e["title"] = title.strip()
                    if venue:
                        e["venue"] = venue.strip()
                    self._write_local_data(data)
                    return self._hydrate_event(e)
        return None

    def delete_event(self, event_id: str) -> bool:
        if self.live_aws:
            try:
                self.tables["events"].delete_item(
                    Key={"event_id": event_id},
                    ConditionExpression="attribute_exists(event_id)",
                )
                return True
            except ClientError:
                return False
        with self._lock:
            data = self._read_local_data()
            before_len = len(data["events"])
            data["events"] = [e for e in data["events"] if e["event_id"] != event_id]
            if len(data["events"]) == before_len:
                return False
            self._write_local_data(data)
            return True

    # ---------- Bookings CRUD ----------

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

        with self._lock:
            evt = self.get_event(event_id)
            if not evt:
                return None, "Event not found."
            if not evt.get("approved", True) or evt["status"] in ("SUSPENDED", "COMPLETED"):
                return None, f"Event is currently {evt['status']} and cannot accept bookings."

            tiers = evt["tiers"]
            selected = next((t for t in tiers if t["id"] == tier_id), None)
            if not selected:
                return None, "Selected ticket tier does not exist."
            if int(selected["available"]) < quantity:
                return None, f"Only {selected['available']} seats remaining in {selected['name']}."

            selected["available"] = int(selected["available"]) - quantity

            booking = {
                "booking_id": f"bkg_{secrets.token_hex(4)}",
                "ticket_code": f"SS-{secrets.token_hex(2).upper()}-{secrets.token_hex(2).upper()}",
                "event_id": event_id,
                "event_title": evt["title"],
                "event_date": evt["event_date"],
                "event_time": evt["event_time"],
                "venue": f"{evt['venue']}, {evt['city']}",
                "user_id": user["user_id"],
                "user_name": user["name"],
                "user_email": user["email"],
                "contact_phone": contact_phone.strip() or user["phone"],
                "tier_id": selected["id"],
                "tier_name": selected["name"],
                "quantity": quantity,
                "unit_price": int(selected["price"]),
                "total_amount": int(selected["price"]) * quantity,
                "status": "CONFIRMED",
                "booked_at": utc_now_iso(),
            }

            if self.live_aws:
                self.tables["events"].update_item(
                    Key={"event_id": event_id},
                    UpdateExpression="SET tiers = :tiers",
                    ExpressionAttributeValues={":tiers": _to_dynamo(tiers)},
                )
                self.tables["bookings"].put_item(Item=_to_dynamo(booking))
            else:
                data = self._read_local_data()
                for e in data["events"]:
                    if e["event_id"] == event_id:
                        e["tiers"] = tiers
                        break
                data["bookings"].append(booking)
                self._write_local_data(data)

        self.publish_sns(
            subject=f"[SportSphere] E-Ticket Confirmed • {booking['ticket_code']}",
            message=(
                f"{user['name']} booked {quantity}x {selected['name']} for {evt['title']} "
                f"({evt['event_date']} {evt['event_time']}). Total ₹{booking['total_amount']}."
            ),
            recipient=f"{user['email']} ({booking['contact_phone']})",
            target_role=user["role"],
            event_id=event_id,
            channel="EMAIL/SMS",
        )
        return booking, None

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        if self.live_aws:
            resp = self.tables["bookings"].get_item(Key={"booking_id": booking_id})
            item = resp.get("Item")
            return _from_dynamo(item) if item else None
        bookings = self._read_local_data().get("bookings", [])
        return next((b for b in bookings if b.get("booking_id") == booking_id), None)

    def list_bookings_by_user(self, user_id: str) -> list[dict[str, Any]]:
        all_b = self.list_all_bookings()
        return [b for b in all_b if b.get("user_id") == user_id]

    def list_all_bookings(self) -> list[dict[str, Any]]:
        bookings = (
            self._ddb_scan_all("bookings")
            if self.live_aws
            else list(self._read_local_data().get("bookings", []))
        )
        bookings.sort(key=lambda x: x.get("booked_at", ""), reverse=True)
        return bookings

    def cancel_booking(self, booking_id: str, user_id: str, is_admin: bool = False) -> tuple[bool, str]:
        with self._lock:
            bkg = self.get_booking(booking_id)
            if not bkg:
                return False, "Booking not found."
            if not is_admin and bkg["user_id"] != user_id:
                return False, "You do not have permission to cancel this ticket."
            if bkg["status"] == "CANCELLED":
                return False, "Booking is already cancelled."

            evt = self.get_event(bkg["event_id"])
            if evt:
                tiers = evt["tiers"]
                for t in tiers:
                    if t["id"] == bkg["tier_id"]:
                        t["available"] = min(int(t["total"]), int(t["available"]) + int(bkg["quantity"]))
                if self.live_aws:
                    self.tables["events"].update_item(
                        Key={"event_id": evt["event_id"]},
                        UpdateExpression="SET tiers = :tiers",
                        ExpressionAttributeValues={":tiers": _to_dynamo(tiers)},
                    )
                else:
                    data = self._read_local_data()
                    for e in data["events"]:
                        if e["event_id"] == evt["event_id"]:
                            e["tiers"] = tiers
                            break
                    self._write_local_data(data)

            if self.live_aws:
                self.tables["bookings"].update_item(
                    Key={"booking_id": booking_id},
                    UpdateExpression="SET #s = :s",
                    ExpressionAttributeNames={"#s": "status"},
                    ExpressionAttributeValues={":s": "CANCELLED"},
                )
            else:
                data = self._read_local_data()
                for b in data["bookings"]:
                    if b["booking_id"] == booking_id:
                        b["status"] = "CANCELLED"
                        break
                self._write_local_data(data)

        self.publish_sns(
            subject=f"[SportSphere] Ticket Cancelled • {bkg['ticket_code']}",
            message=f"{bkg['quantity']}x {bkg['tier_name']} released back to live seat pool for {bkg['event_title']}.",
            recipient=bkg["user_email"],
            target_role="attendee",
            event_id=bkg["event_id"],
            channel="EMAIL/SMS",
        )
        return True, "Ticket cancelled and seats restored."

    # ---------- Amazon SNS Publish & Logs ----------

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
        delivery_status = "SIMULATED_DELIVERED"
        now = utc_now_iso()

        if self.live_aws and self.sns is not None:
            try:
                resp = self.sns.publish(
                    TopicArn=self.cfg.SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "target_role": {"DataType": "String", "StringValue": target_role},
                        "channel": {"DataType": "String", "StringValue": channel},
                    },
                )
                message_id = resp.get("MessageId", message_id)
                delivery_status = "AWS_SNS_PUBLISHED"
            except (ClientError, BotoCoreError, Exception) as exc:
                delivery_status = f"SNS_ERROR_FALLBACK ({type(exc).__name__})"

        entry = {
            "message_id": message_id,
            "topic_arn": self.cfg.SNS_TOPIC_ARN,
            "subject": subject,
            "message": message,
            "target_role": target_role,
            "recipient": recipient,
            "event_id": event_id,
            "channel": channel,
            "delivery_status": delivery_status,
            "timestamp": now,
        }

        if self.live_aws:
            try:
                self.tables["sns_logs"].put_item(Item=_to_dynamo(entry))
            except Exception:
                pass
        else:
            with self._lock:
                data = self._read_local_data()
                data["sns_logs"].append(entry)
                self._write_local_data(data)

        return entry

    def list_sns_logs(self, limit: int = 40) -> list[dict[str, Any]]:
        logs = (
            self._ddb_scan_all("sns_logs")
            if self.live_aws
            else list(self._read_local_data().get("sns_logs", []))
        )
        logs.reverse()
        logs.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
        return logs[:limit]

    # ---------- Platform Metrics ----------

    def get_platform_metrics(self) -> dict[str, Any]:
        events = self.list_events(include_unapproved=True)
        bookings = self.list_all_bookings()
        confirmed = [b for b in bookings if b.get("status") == "CONFIRMED"]
        revenue = sum(int(b.get("total_amount", 0)) for b in confirmed)
        tickets_sold = sum(int(b.get("quantity", 0)) for b in confirmed)
        live_events = sum(1 for e in events if e.get("status") == "LIVE NOW")
        total_capacity = sum(int(e.get("total_seats", 0)) for e in events)
        total_available = sum(int(e.get("available_seats", 0)) for e in events)

        return {
            "total_events": len(events),
            "live_events": live_events,
            "tickets_sold": tickets_sold,
            "total_bookings": len(confirmed),
            "total_revenue": revenue,
            "total_capacity": total_capacity,
            "total_available": total_available,
            "occupancy_pct": round(((total_capacity - total_available) / total_capacity) * 100, 1)
            if total_capacity
            else 0,
            "users_count": len(self.list_users()),
            "sns_count": len(self.list_sns_logs(limit=250)),
        }


# ---------------------------------------------------------------------------
# Flask Application Initialization & Helpers
# ---------------------------------------------------------------------------

app = Flask(__name__)
app.config.from_object(Config)
store = SportSphereStore(Config)


def generate_qr_matrix(seed_text: str, size: int = 21) -> list[list[int]]:
    """Deterministic 21x21 QR-style gate matrix rendered directly as inline SVG."""
    digest = hashlib.sha256(seed_text.encode("utf-8")).digest()
    matrix = [[0 for _ in range(size)] for _ in range(size)]

    def draw_finder(top: int, left: int) -> None:
        for r in range(7):
            for c in range(7):
                border = r in (0, 6) or c in (0, 6)
                center = 2 <= r <= 4 and 2 <= c <= 4
                matrix[top + r][left + c] = 1 if (border or center) else 0

    draw_finder(0, 0)
    draw_finder(0, size - 7)
    draw_finder(size - 7, 0)

    bit_idx = 0
    for r in range(size):
        for c in range(size):
            if (r < 8 and c < 8) or (r < 8 and c >= size - 8) or (r >= size - 8 and c < 8):
                continue
            byte = digest[(bit_idx // 8) % len(digest)]
            matrix[r][c] = 1 if ((byte >> (bit_idx % 8)) & 1) else 0
            bit_idx += 1
    return matrix


def sport_image_filename(sport: str) -> str:
    """Resolve the matching sport photo inside static/images/ with safe fallback."""
    slug = "".join(ch for ch in sport.lower().strip() if ch.isalnum())
    for ext in ("jpg", "jpeg", "png", "webp", "svg"):
        candidate = f"{slug}.{ext}"
        full_path = os.path.join(BASE_DIR, "static", "images", candidate)
        if os.path.exists(full_path):
            return f"images/{candidate}"
    return "images/sportsphere-hero.svg"


app.jinja_env.globals.update(
    generate_qr_matrix=generate_qr_matrix,
    sport_image_filename=sport_image_filename,
)


@app.before_request
def load_request_context() -> None:
    user_id = session.get("user_id")
    g.user = store.get_user_by_id(user_id) if user_id else None
    g.cloud_status = store.get_cloud_status()


def login_required(view: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(view)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        if g.user is None:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required"}), 401
            flash("Please sign in first to browse events and book SportSphere tickets.", "info")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def role_required(*roles: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorator(view: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(view)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            if g.user is None:
                if request.path.startswith("/api/"):
                    return jsonify({"error": "Authentication required"}), 401
                return redirect(url_for("login", next=request.path))
            if g.user["role"] not in roles:
                if request.path.startswith("/api/"):
                    return jsonify({"error": "Insufficient role permissions"}), 403
                flash("Your account role does not have access to that workspace.", "error")
                return redirect(url_for("events"))
            return view(*args, **kwargs)

        return wrapped

    return decorator


def _landing_for_role(role: str) -> str:
    if role == "admin":
        return url_for("admin_dashboard")
    if role == "organizer":
        return url_for("organizer_dashboard")
    return url_for("events")


# ---------------------------------------------------------------------------
# Web Routes (HTML Pages)
# ---------------------------------------------------------------------------


@app.route("/")
def index() -> Any:
    if g.user is not None:
        return redirect(_landing_for_role(g.user["role"]))
    return render_template("index.html", active_tab="login")


@app.route("/login", methods=["GET", "POST"])
def login() -> Any:
    if g.user is not None:
        return redirect(_landing_for_role(g.user["role"]))

    if request.method == "POST":
        email = request.form.get("email", "").strip()
        password = request.form.get("password", "")
        user = store.get_user_by_email(email)
        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password. Try a 1-Tap Demo Role or register.", "error")
            return render_template("index.html", active_tab="login"), 401

        session.clear()
        session["user_id"] = user["user_id"]
        flash(f"Welcome back, {user['name']}! Cloud session verified.", "success")
        next_url = request.args.get("next")
        if next_url and next_url.startswith("/"):
            return redirect(next_url)
        return redirect(_landing_for_role(user["role"]))

    return render_template("index.html", active_tab="login")


@app.route("/register", methods=["GET", "POST"])
def register() -> Any:
    if g.user is not None:
        return redirect(_landing_for_role(g.user["role"]))

    if request.method == "POST":
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip() or "+91 90000 00000"
        password = request.form.get("password", "")
        role = request.form.get("role", "attendee")

        if not name or "@" not in email or len(password) < 6:
            flash("Please provide your name, a valid email, and a password (min 6 characters).", "error")
            return render_template("index.html", active_tab="register"), 400

        if store.get_user_by_email(email):
            flash("An account with this email already exists. Please sign in.", "error")
            return render_template("index.html", active_tab="login"), 409

        user = store.create_user(name=name, email=email, phone=phone, password=password, role=role)
        session.clear()
        session["user_id"] = user["user_id"]
        flash(f"Welcome to SportSphere, {user['name']}! You can now book stadium tickets.", "success")
        return redirect(_landing_for_role(user["role"]))

    return render_template("index.html", active_tab="register")


@app.route("/demo-login/<role>")
def demo_login(role: str) -> Any:
    demo_emails = {
        "attendee": "alex@sportsphere.io",
        "organizer": "maya@sportsphere.io",
        "admin": "admin@sportsphere.io",
    }
    email = demo_emails.get(role)
    if not email:
        flash("Unknown demo role.", "error")
        return redirect(url_for("login"))

    user = store.get_user_by_email(email)
    if not user:
        flash("Demo user unavailable.", "error")
        return redirect(url_for("login"))

    session.clear()
    session["user_id"] = user["user_id"]
    flash(f"Signed in as {user['name']} ({role.title()} Demo).", "success")
    return redirect(_landing_for_role(user["role"]))


@app.route("/logout")
def logout() -> Any:
    session.clear()
    flash("Signed out securely.", "info")
    return redirect(url_for("index"))


@app.route("/events")
@login_required
def events() -> Any:
    sport_filter = request.args.get("sport", "All")
    query = request.args.get("q", "").strip().lower()
    all_events = store.list_events(include_unapproved=False)

    sports_list = ["All"] + sorted({e["sport"] for e in all_events})
    filtered = [
        evt
        for evt in all_events
        if (sport_filter == "All" or evt["sport"].lower() == sport_filter.lower())
        and (
            not query
            or query in evt["title"].lower()
            or query in evt["city"].lower()
            or query in evt["venue"].lower()
        )
    ]

    return render_template(
        "events.html",
        events=filtered,
        sports_list=sports_list,
        sport_filter=sport_filter,
        search_query=request.args.get("q", ""),
        sns_feed=store.list_sns_logs(limit=6),
    )


@app.route("/book/<event_id>", methods=["GET", "POST"])
@login_required
def book_event(event_id: str) -> Any:
    event = store.get_event(event_id)
    if not event:
        flash("Event not found.", "error")
        return redirect(url_for("events"))

    if request.method == "POST":
        tier_id = request.form.get("tier_id", "")
        try:
            quantity = int(request.form.get("quantity", 1))
        except ValueError:
            quantity = 1
        contact_phone = request.form.get("contact_phone", g.user["phone"])

        booking, error = store.book_tickets(
            event_id=event_id,
            user=g.user,
            tier_id=tier_id,
            quantity=quantity,
            contact_phone=contact_phone,
        )
        if error or not booking:
            flash(error or "Booking failed.", "error")
            return redirect(url_for("book_event", event_id=event_id))

        flash(f"Booking confirmed! E-Ticket {booking['ticket_code']} issued & SNS alert sent.", "success")
        return redirect(url_for("ticket_pass", booking_id=booking["booking_id"]))

    return render_template("book.html", event=event)


@app.route("/my-tickets")
@login_required
def my_tickets() -> Any:
    bookings = store.list_bookings_by_user(g.user["user_id"])
    return render_template("my_tickets.html", bookings=bookings)


@app.route("/ticket/<booking_id>")
@login_required
def ticket_pass(booking_id: str) -> Any:
    booking = store.get_booking(booking_id)
    if not booking:
        flash("Ticket not found.", "error")
        return redirect(url_for("my_tickets"))
    if booking["user_id"] != g.user["user_id"] and g.user["role"] not in ("admin", "organizer"):
        flash("Unauthorized to view this ticket.", "error")
        return redirect(url_for("my_tickets"))
    return render_template("ticket_pass.html", booking=booking)


@app.route("/ticket/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_ticket(booking_id: str) -> Any:
    ok, msg = store.cancel_booking(
        booking_id=booking_id,
        user_id=g.user["user_id"],
        is_admin=(g.user["role"] == "admin"),
    )
    flash(msg, "success" if ok else "error")
    return redirect(url_for("my_tickets"))


@app.route("/organizer", methods=["GET", "POST"])
@role_required("organizer", "admin")
def organizer_dashboard() -> Any:
    if request.method == "POST":
        title = request.form.get("title", "").strip()
        sport = request.form.get("sport", "Cricket")
        venue = request.form.get("venue", "").strip()
        city = request.form.get("city", "").strip()
        event_date = request.form.get("event_date", "").strip()
        event_time = request.form.get("event_time", "19:00 IST").strip()
        status = request.form.get("status", "UPCOMING")
        description = request.form.get("description", "").strip()

        def to_int(val: str | None, fallback: int) -> int:
            try:
                return max(1, int(val or fallback))
            except ValueError:
                return fallback

        tiers = [
            {
                "id": "vip",
                "name": "VIP Hospitality",
                "price": to_int(request.form.get("vip_price"), 2199),
                "total": to_int(request.form.get("vip_seats"), 50),
                "available": to_int(request.form.get("vip_seats"), 50),
            },
            {
                "id": "premium",
                "name": "Premium Stand",
                "price": to_int(request.form.get("prem_price"), 999),
                "total": to_int(request.form.get("prem_seats"), 200),
                "available": to_int(request.form.get("prem_seats"), 200),
            },
            {
                "id": "general",
                "name": "General Admission",
                "price": to_int(request.form.get("gen_price"), 449),
                "total": to_int(request.form.get("gen_seats"), 450),
                "available": to_int(request.form.get("gen_seats"), 450),
            },
        ]

        if not title or not venue or not city or not event_date:
            flash("Please complete title, venue, city, and event date.", "error")
        else:
            evt = store.create_event(
                title=title,
                sport=sport,
                venue=venue,
                city=city,
                event_date=event_date,
                event_time=event_time,
                organizer_id=g.user["user_id"],
                organizer_name=g.user["name"],
                description=description,
                tiers=tiers,
                status=status,
            )
            flash(f"Event '{evt['title']}' created & Amazon SNS broadcast dispatched!", "success")
            return redirect(url_for("organizer_dashboard"))

    return render_template(
        "organizer.html",
        events=store.list_events(include_unapproved=True),
        bookings=store.list_all_bookings()[:12],
        metrics=store.get_platform_metrics(),
        sns_logs=store.list_sns_logs(limit=15),
    )


@app.route("/admin")
@role_required("admin")
def admin_dashboard() -> Any:
    return render_template(
        "admin.html",
        metrics=store.get_platform_metrics(),
        events=store.list_events(include_unapproved=True),
        users=store.list_users(),
        bookings=store.list_all_bookings()[:20],
        sns_logs=store.list_sns_logs(limit=30),
    )


# ---------------------------------------------------------------------------
# REST JSON API Endpoints
# ---------------------------------------------------------------------------


@app.route("/health")
@app.route("/api/health")
def api_health() -> Any:
    return jsonify({"status": "ok", "service": "SportSphere", "cloud": store.get_cloud_status()})


@app.route("/api/events", methods=["GET", "POST"])
def api_events() -> Any:
    if request.method == "GET":
        if g.user is None:
            return jsonify({"error": "Authentication required"}), 401
        sport_filter = request.args.get("sport", "All")
        query = request.args.get("q", "").strip().lower()
        items = store.list_events(include_unapproved=(g.user["role"] in ("admin", "organizer")))
        if sport_filter != "All":
            items = [e for e in items if e["sport"].lower() == sport_filter.lower()]
        if query:
            items = [
                e for e in items
                if query in e["title"].lower() or query in e["city"].lower() or query in e["venue"].lower()
            ]
        return jsonify({"events": items, "count": len(items)})

    if g.user is None:
        return jsonify({"error": "Authentication required"}), 401
    if g.user["role"] not in ("organizer", "admin"):
        return jsonify({"error": "Organizer or Admin role required"}), 403

    data = request.get_json(silent=True) or {}
    title = (data.get("title") or "").strip()
    venue = (data.get("venue") or "").strip()
    city = (data.get("city") or "").strip()
    event_date = (data.get("event_date") or "").strip()
    if not title or not venue or not city or not event_date:
        return jsonify({"error": "title, venue, city, and event_date are required"}), 400

    tiers = data.get("tiers") or [
        {"id": "vip", "name": "VIP Hospitality", "price": 2199, "total": 50, "available": 50},
        {"id": "premium", "name": "Premium Stand", "price": 999, "total": 200, "available": 200},
        {"id": "general", "name": "General Admission", "price": 449, "total": 450, "available": 450},
    ]
    evt = store.create_event(
        title=title,
        sport=data.get("sport", "Cricket"),
        venue=venue,
        city=city,
        event_date=event_date,
        event_time=data.get("event_time", "19:30 IST"),
        organizer_id=g.user["user_id"],
        organizer_name=g.user["name"],
        description=data.get("description", ""),
        tiers=tiers,
        status=data.get("status", "UPCOMING"),
        live_score=data.get("live_score", ""),
    )
    return jsonify({"ok": True, "event": evt}), 201


@app.route("/api/events/<event_id>", methods=["GET", "PUT", "DELETE"])
@login_required
def api_event_detail(event_id: str) -> Any:
    if request.method == "GET":
        evt = store.get_event(event_id)
        if not evt:
            return jsonify({"error": "Event not found"}), 404
        return jsonify({"event": evt})

    if g.user["role"] not in ("organizer", "admin"):
        return jsonify({"error": "Organizer or Admin role required"}), 403

    if request.method == "DELETE":
        if not store.delete_event(event_id):
            return jsonify({"error": "Event not found"}), 404
        return jsonify({"ok": True, "deleted_event_id": event_id})

    payload = request.get_json(silent=True) or {}
    updated = store.update_event(
        event_id=event_id,
        status=payload.get("status"),
        live_score=payload.get("live_score"),
        title=payload.get("title"),
        venue=payload.get("venue"),
    )
    if not updated:
        return jsonify({"error": "Event not found"}), 404
    store.publish_sns(
        subject=f"[Live Update] {updated['title']}",
        message=f"Status: {updated['status']} • {updated['live_score']}",
        recipient="Event Ticket Holders",
        target_role="attendee",
        event_id=event_id,
        channel="TOPIC_BROADCAST",
    )
    return jsonify({"ok": True, "event": updated})


@app.route("/api/events/<event_id>/telemetry", methods=["POST"])
@role_required("organizer", "admin")
def api_update_telemetry(event_id: str) -> Any:
    data = request.get_json(silent=True) or request.form
    updated = store.update_event(
        event_id=event_id,
        status=data.get("status"),
        live_score=data.get("live_score"),
    )
    if not updated:
        return jsonify({"error": "Event not found"}), 404

    store.publish_sns(
        subject=f"[Live Update] {updated['title']}",
        message=f"Status: {updated['status']} • {updated['live_score']}",
        recipient="Event Ticket Holders",
        target_role="attendee",
        event_id=event_id,
        channel="TOPIC_BROADCAST",
    )
    if request.is_json:
        return jsonify({"ok": True, "event": updated})
    flash(f"Live telemetry updated for {updated['title']} & SNS alert dispatched.", "success")
    return redirect(request.referrer or url_for("organizer_dashboard"))


@app.route("/api/bookings", methods=["GET", "POST"])
@login_required
def api_bookings() -> Any:
    if request.method == "GET":
        items = (
            store.list_all_bookings()
            if g.user["role"] in ("admin", "organizer")
            else store.list_bookings_by_user(g.user["user_id"])
        )
        return jsonify({"bookings": items, "count": len(items)})

    data = request.get_json(silent=True) or {}
    event_id = (data.get("event_id") or "").strip()
    tier_id = (data.get("tier_id") or "").strip()
    try:
        quantity = int(data.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "quantity must be an integer"}), 400
    contact_phone = (data.get("contact_phone") or g.user["phone"]).strip()

    booking, err = store.book_tickets(
        event_id=event_id,
        user=g.user,
        tier_id=tier_id,
        quantity=quantity,
        contact_phone=contact_phone,
    )
    if err or not booking:
        return jsonify({"error": err or "Booking failed"}), 400
    return jsonify({"ok": True, "booking": booking}), 201


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@login_required
def api_cancel_booking(booking_id: str) -> Any:
    ok, msg = store.cancel_booking(
        booking_id=booking_id,
        user_id=g.user["user_id"],
        is_admin=(g.user["role"] == "admin"),
    )
    if not ok:
        return jsonify({"error": msg}), 400
    return jsonify({"ok": True, "message": msg})


@app.route("/api/live-pulse")
@login_required
def api_live_pulse() -> Any:
    events_list = store.list_events(include_unapproved=False)
    event_summaries = [
        {
            "event_id": e["event_id"],
            "status": e["status"],
            "live_score": e["live_score"],
            "available_seats": e["available_seats"],
            "total_seats": e["total_seats"],
            "fill_pct": e["fill_pct"],
        }
        for e in events_list
    ]
    return jsonify(
        {
            "events": event_summaries,
            "metrics": store.get_platform_metrics(),
            "sns_logs": store.list_sns_logs(limit=8),
            "cloud": store.get_cloud_status(),
        }
    )


@app.route("/api/sns", methods=["GET"])
@login_required
def api_list_sns() -> Any:
    return jsonify({"sns_logs": store.list_sns_logs(limit=30)})


@app.route("/api/sns/publish", methods=["POST"])
@role_required("organizer", "admin")
def api_publish_sns() -> Any:
    data = request.get_json(silent=True) or request.form
    subject = (data.get("subject") or "").strip()
    message = (data.get("message") or "").strip()
    target_role = (data.get("target_role") or "attendee").strip()
    if not subject or not message:
        if request.is_json:
            return jsonify({"error": "subject and message are required"}), 400
        flash("Subject and message are required for SNS broadcast.", "error")
        return redirect(request.referrer or url_for("organizer_dashboard"))

    entry = store.publish_sns(
        subject=subject,
        message=message,
        recipient=f"All {target_role.title()} Subscribers",
        target_role=target_role,
        channel="TOPIC_BROADCAST",
    )
    if request.is_json:
        return jsonify({"ok": True, "sns": entry}), 201
    flash(f"SNS Alert '{subject}' published ({entry['message_id']}).", "success")
    return redirect(request.referrer or url_for("organizer_dashboard"))


@app.route("/api/admin/events/<event_id>/toggle", methods=["POST"])
@role_required("admin")
def api_admin_toggle_event(event_id: str) -> Any:
    evt = store.get_event(event_id)
    if not evt:
        if request.is_json:
            return jsonify({"error": "Event not found"}), 404
        flash("Event not found.", "error")
        return redirect(url_for("admin_dashboard"))
    new_status = "SUSPENDED" if evt["status"] != "SUSPENDED" else "UPCOMING"
    new_approved = new_status != "SUSPENDED"
    updated = store.update_event(event_id=event_id, status=new_status, approved=new_approved)
    if request.is_json:
        return jsonify({"ok": True, "event": updated})
    flash(f"Event '{evt['title']}' status changed to {new_status}.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/api/admin/users/<user_id>/role", methods=["POST", "PATCH"])
@role_required("admin")
def api_admin_user_role(user_id: str) -> Any:
    data = request.get_json(silent=True) or request.form
    new_role = (data.get("role") or "attendee").strip()
    ok = store.update_user_role(user_id, new_role)
    if request.is_json:
        if not ok:
            return jsonify({"error": "Invalid role or user not found"}), 400
        return jsonify({"ok": True, "user_id": user_id, "role": new_role})
    flash("User role updated." if ok else "Failed to update user role.", "success" if ok else "error")
    return redirect(url_for("admin_dashboard"))


if __name__ == "__main__":
    app.run(host=Config.HOST, port=Config.PORT, debug=False)
