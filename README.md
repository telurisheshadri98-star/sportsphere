# SportSphere: Cloud-Based Sports Event Management and Ticketing Platform

**SportSphere** is a cloud-enabled, Flask-based web platform designed to streamline sports event management, ticket booking, real-time data tracking, and administrative controls. Engineered for **AWS EC2** with **Amazon DynamoDB** and **Amazon SNS** integrations, it empowers **Attendees**, **Organizers**, and **Administrators** through role-specific interfaces.

---

## Key Features

- **Login-First Security Gate**: Visitors sign in or register first (`Attendee` or `Organizer` roles) with Werkzeug password hashing and signed Flask sessions, plus 1-tap demo role accounts for rapid evaluation.
- **Attendee Ticket Booking & Digital QR Passes**:
  - Browse live and upcoming sports events with sport category filters and search.
  - Real-time seat availability bars and live match telemetry (`/api/live-pulse`).
  - Interactive ticket tier selection (`VIP`, `Premium`, `General`), atomic seat reservation, and instant scannable **QR E-Ticket Pass** (`SS-XXXX-XXXX`).
  - Ticket cancellation with automatic seat restoration.
- **Organizer Studio**:
  - Create new sports events with multi-tier pricing and capacity.
  - Update live match scores and statuses (`UPCOMING`, `LIVE NOW`, `COMPLETED`).
  - Publish real-time fan alerts via **Amazon SNS**.
- **Administrator Control Center**:
  - Platform KPIs (revenue, confirmed bookings, occupancy %, registered users, SNS count).
  - AWS Cloud Telemetry monitor (`DynamoDB` table counts & `SNS` Topic ARN).
  - Event moderation (Suspend / Restore) and User Role governance.
  - Full Amazon SNS delivery audit log.

---

## Cloud Architecture (AWS EC2 + DynamoDB + SNS)

```mermaid
flowchart LR
    U[Web & Mobile Users] --> EC2[AWS EC2 / Flask + Gunicorn]
    EC2 --> DDB[(Amazon DynamoDB\nUsers / Events / Bookings / SNSLogs)]
    EC2 --> SNS[Amazon SNS Topic\nSMS & Email Alerts]
```

By default, SportSphere runs in **Cloud Sandbox Mode** (SQLite using the exact DynamoDB item schema + local SNS Topic dispatcher) so it works immediately with zero AWS setup. Set `AWS_MODE=live` on AWS EC2 with an IAM role attached to connect directly to **Amazon DynamoDB** and **Amazon SNS** via `boto3`.

---

## Quick Start (Local)

```bash
python -m venv .venv
# Windows
.\.venv\Scripts\activate
pip install -r requirements.txt
python app.py
```

Open `http://127.0.0.1:5000` in your browser.

### Demo Accounts
| Role | Email | Password |
| :--- | :--- | :--- |
| Attendee | `alex@sportsphere.io` | `Demo@123` |
| Organizer | `maya@sportsphere.io` | `Demo@123` |
| Admin | `admin@sportsphere.io` | `Admin@123` |

---

## AWS EC2 Production Deployment

1. Launch an Ubuntu EC2 instance and open inbound TCP port `80` / `5000`.
2. Attach an IAM Role with `AmazonDynamoDBFullAccess` and `AmazonSNSFullAccess`.
3. Run `bash deploy_ec2.sh` or launch with Gunicorn:
   ```bash
   export AWS_MODE=live
   export AWS_REGION=ap-south-1
   export SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:<account-id>:SportSphere-Event-Alerts
   gunicorn -w 4 -b 0.0.0.0:5000 app:app
   ```
