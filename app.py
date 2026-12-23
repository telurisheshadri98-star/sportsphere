"""
SportSphere: Cloud-Based Sports Event Management and Ticketing Platform.
Flask application designed for AWS EC2 with Amazon DynamoDB & Amazon SNS.
"""

from __future__ import annotations

import hashlib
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
from werkzeug.security import check_password_hash

from aws_services import CloudDataLayer
from config import Config

app = Flask(__name__)
app.config.from_object(Config)
cloud = CloudDataLayer(Config)


def generate_qr_matrix(seed_text: str, size: int = 21) -> list[list[int]]:
    """Generate a deterministic QR-like 21x21 matrix with finder patterns for visual E-Tickets."""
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
            in_tl = r < 8 and c < 8
            in_tr = r < 8 and c >= size - 8
            in_bl = r >= size - 8 and c < 8
            if in_tl or in_tr or in_bl:
                continue
            byte = digest[(bit_idx // 8) % len(digest)]
            matrix[r][c] = 1 if ((byte >> (bit_idx % 8)) & 1) else 0
            bit_idx += 1
    return matrix


app.jinja_env.globals.update(generate_qr_matrix=generate_qr_matrix)


@app.before_request
def load_logged_in_user() -> None:
    user_id = session.get("user_id")
    g.user = cloud.get_user_by_id(user_id) if user_id else None
    g.cloud_status = cloud.get_cloud_status()


def login_required(view: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(view)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        if g.user is None:
            flash("Please sign in to access SportSphere events and ticket booking.", "info")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def role_required(*roles: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorator(view: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(view)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            if g.user is None:
                return redirect(url_for("login", next=request.path))
            if g.user["role"] not in roles:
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


# ---------- Health & Entry ----------


@app.route("/health")
def health() -> Any:
    return jsonify({"status": "ok", "service": "SportSphere", "cloud": cloud.get_cloud_status()})


@app.route("/")
def index() -> Any:
    if g.user is None:
        return redirect(url_for("login"))
    return redirect(_landing_for_role(g.user["role"]))


# ---------- Auth Routes (Login First) ----------


@app.route("/login", methods=["GET", "POST"])
def login() -> Any:
    if g.user is not None:
        return redirect(_landing_for_role(g.user["role"]))

    if request.method == "POST":
        email = request.form.get("email", "").strip()
        password = request.form.get("password", "")
        user = cloud.get_user_by_email(email)
        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password. Try a Demo Role button below or register.", "error")
            return render_template("login.html", active_tab="login")

        session.clear()
        session["user_id"] = user["user_id"]
        flash(f"Welcome back, {user['name']}! Cloud session verified.", "success")
        next_url = request.args.get("next")
        if next_url and next_url.startswith("/"):
            return redirect(next_url)
        return redirect(_landing_for_role(user["role"]))

    return render_template("login.html", active_tab="login")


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

        if not name or not email or len(password) < 6:
            flash("Please provide your name, valid email, and a password (min 6 characters).", "error")
            return render_template("login.html", active_tab="register")

        if cloud.get_user_by_email(email):
            flash("An account with this email already exists. Please sign in.", "error")
            return render_template("login.html", active_tab="login")

        user = cloud.create_user(name=name, email=email, phone=phone, password=password, role=role)
        session.clear()
        session["user_id"] = user["user_id"]
        flash(f"Welcome to SportSphere, {user['name']}! Your account is ready to book tickets.", "success")
        return redirect(_landing_for_role(user["role"]))

    return render_template("login.html", active_tab="register")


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

    user = cloud.get_user_by_email(email)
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
    flash("You have been signed out securely.", "info")
    return redirect(url_for("login"))


# ---------- Attendee Events & Ticket Booking ----------


@app.route("/events")
@login_required
def events() -> Any:
    sport_filter = request.args.get("sport", "All")
    query = request.args.get("q", "").strip().lower()
    all_events = cloud.list_events(include_unapproved=False)

    sports_list = ["All"] + sorted({e["sport"] for e in all_events})
    filtered = []
    for evt in all_events:
        if sport_filter != "All" and evt["sport"].lower() != sport_filter.lower():
            continue
        if query and query not in evt["title"].lower() and query not in evt["city"].lower() and query not in evt["venue"].lower():
            continue
        filtered.append(evt)

    sns_feed = cloud.list_sns_logs(limit=6)
    return render_template(
        "events.html",
        events=filtered,
        sports_list=sports_list,
        sport_filter=sport_filter,
        search_query=request.args.get("q", ""),
        sns_feed=sns_feed,
    )


@app.route("/book/<event_id>", methods=["GET", "POST"])
@login_required
def book_event(event_id: str) -> Any:
    event = cloud.get_event(event_id)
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

        booking, error = cloud.book_tickets(
            event_id=event_id,
            user=g.user,
            tier_id=tier_id,
            quantity=quantity,
            contact_phone=contact_phone,
        )
        if error or not booking:
            flash(error or "Booking failed.", "error")
            return redirect(url_for("book_event", event_id=event_id))

        flash(
            f"Booking confirmed! E-Ticket {booking['ticket_code']} issued & SNS alert sent.",
            "success",
        )
        return redirect(url_for("ticket_pass", booking_id=booking["booking_id"]))

    return render_template("book.html", event=event)


@app.route("/my-tickets")
@login_required
def my_tickets() -> Any:
    bookings = cloud.list_bookings_by_user(g.user["user_id"])
    return render_template("my_tickets.html", bookings=bookings)


@app.route("/ticket/<booking_id>")
@login_required
def ticket_pass(booking_id: str) -> Any:
    booking = cloud.get_booking(booking_id)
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
    ok, msg = cloud.cancel_booking(
        booking_id=booking_id,
        user_id=g.user["user_id"],
        is_admin=(g.user["role"] == "admin"),
    )
    flash(msg, "success" if ok else "error")
    return redirect(url_for("my_tickets"))


# ---------- Organizer Workspace ----------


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
        description = request.form.get("description", "").strip() or "Official SportSphere cloud-ticketed sporting event."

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
            evt = cloud.create_event(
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
            flash(f"Event '{evt['title']}' published to DynamoDB & SNS alert sent!", "success")
            return redirect(url_for("organizer_dashboard"))

    events_list = cloud.list_events(include_unapproved=True)
    all_bookings = cloud.list_all_bookings()
    metrics = cloud.get_platform_metrics()
    sns_logs = cloud.list_sns_logs(limit=15)
    return render_template(
        "organizer.html",
        events=events_list,
        bookings=all_bookings[:12],
        metrics=metrics,
        sns_logs=sns_logs,
    )


# ---------- Admin Control Center ----------


@app.route("/admin")
@role_required("admin")
def admin_dashboard() -> Any:
    metrics = cloud.get_platform_metrics()
    events_list = cloud.list_events(include_unapproved=True)
    users_list = cloud.list_users()
    bookings_list = cloud.list_all_bookings()
    sns_logs = cloud.list_sns_logs(limit=30)
    return render_template(
        "admin.html",
        metrics=metrics,
        events=events_list,
        users=users_list,
        bookings=bookings_list[:20],
        sns_logs=sns_logs,
    )


# ---------- Real-Time JSON APIs ----------


@app.route("/api/live-pulse")
@login_required
def api_live_pulse() -> Any:
    events_list = cloud.list_events(include_unapproved=False)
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
            "metrics": cloud.get_platform_metrics(),
            "sns_logs": cloud.list_sns_logs(limit=8),
            "cloud": cloud.get_cloud_status(),
        }
    )


@app.route("/api/events/<event_id>/telemetry", methods=["POST"])
@role_required("organizer", "admin")
def api_update_telemetry(event_id: str) -> Any:
    data = request.get_json(silent=True) or request.form
    status = data.get("status")
    live_score = data.get("live_score")
    updated = cloud.update_event_telemetry(event_id=event_id, status=status, live_score=live_score)
    if not updated:
        return jsonify({"error": "Event not found"}), 404

    cloud.publish_sns(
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


@app.route("/api/sns/publish", methods=["POST"])
@role_required("organizer", "admin")
def api_publish_sns() -> Any:
    data = request.get_json(silent=True) or request.form
    subject = (data.get("subject") or "").strip()
    message = (data.get("message") or "").strip()
    target_role = (data.get("target_role") or "attendee").strip()
    if not subject or not message:
        if request.is_json:
            return jsonify({"error": "Subject and message are required"}), 400
        flash("Subject and message are required for SNS broadcast.", "error")
        return redirect(request.referrer or url_for("organizer_dashboard"))

    entry = cloud.publish_sns(
        subject=subject,
        message=message,
        recipient=f"All {target_role.title()} Subscribers",
        target_role=target_role,
        channel="TOPIC_BROADCAST",
    )
    if request.is_json:
        return jsonify({"ok": True, "sns": entry})
    flash(f"SNS Alert '{subject}' published ({entry['message_id']}).", "success")
    return redirect(request.referrer or url_for("organizer_dashboard"))


@app.route("/api/admin/events/<event_id>/toggle", methods=["POST"])
@role_required("admin")
def api_admin_toggle_event(event_id: str) -> Any:
    evt = cloud.get_event(event_id)
    if not evt:
        flash("Event not found.", "error")
        return redirect(url_for("admin_dashboard"))
    new_status = "SUSPENDED" if evt["status"] != "SUSPENDED" else "UPCOMING"
    new_approved = 0 if new_status == "SUSPENDED" else 1
    cloud.update_event_telemetry(event_id=event_id, status=new_status, approved=new_approved)
    flash(f"Event '{evt['title']}' status changed to {new_status}.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/api/admin/users/<user_id>/role", methods=["POST"])
@role_required("admin")
def api_admin_user_role(user_id: str) -> Any:
    new_role = request.form.get("role", "attendee")
    if cloud.update_user_role(user_id, new_role):
        flash("User role updated in DynamoDB directory.", "success")
    else:
        flash("Failed to update user role.", "error")
    return redirect(url_for("admin_dashboard"))


if __name__ == "__main__":
    app.run(host=Config.HOST, port=Config.PORT, debug=False)
