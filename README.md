# SportSphere: Cloud-Based Sports Event Management and Ticketing Platform

## 1. Project Overview
**SportSphere** is a cloud-enabled, Flask-based web platform engineered to streamline sports event management, digital ticket booking, real-time match telemetry, and administrative governance. Built for **AWS EC2**, **Amazon DynamoDB**, **AWS IAM Instance Profiles**, and **Amazon SNS**, it provides dedicated role-based workflows for **Attendees**, **Organizers**, and **Administrators**, alongside a zero-config persistent **Local Demo Mode** (`instance/demo_data.json`).

---

## 2. Problem Statement
Traditional sports event ticketing and stadium management workflows suffer from fragmented event listings, manual seat reconciliation, lack of real-time score/gate status updates, and poor visibility across attendees, organizers, and platform administrators. SportSphere solves this by delivering a unified, secure, cloud-backed web platform with login-gated ticket booking, atomic seat inventory updates, instant QR E-Tickets, and automated event-driven fan notifications.

---

## 3. Screenshots

### Login-First Portal (`/`)
![SportSphere Login Portal](screenshots/login.png)

### Live & Upcoming Sports Events with Stadium Photos (`/events`)
![SportSphere Events Storefront](screenshots/events.png)

### Ticket Tier Selection & Atomic Booking (`/book/<event_id>`)
![SportSphere Ticket Booking](screenshots/booking.png)

### Digital QR E-Ticket Pass (`/ticket/<booking_id>`)
![SportSphere QR E-Ticket Pass](screenshots/ticket.png)

### Administrator Cloud Control Center (`/admin`)
![SportSphere Admin Console](screenshots/admin.png)

---

## 4. Key Features
- **Login-First Security Gate (`/`, `/login`, `/register`)**: Role-based authentication using Werkzeug password hashing and signed Flask sessions, plus 1-tap Demo Access for rapid evaluation.
- **Attendee Storefront & Booking (`/events`, `/book/<event_id>`, `/my-tickets`, `/ticket/<booking_id>`)**:
  - Searchable, sport-filterable event catalog (`Cricket`, `Football`, `Basketball`, `Badminton`, `Tennis`, `Athletics`).
  - Tiered seat selection (`VIP`, `Premium`, `General`) with live seat progress bars and dynamic price calculation.
  - Instant scannable **QR E-Ticket Pass** (`SS-XXXX-XXXX`) and one-click cancellation with automatic seat restoration.
  - Live auto-refreshing telemetry & Amazon SNS feed (`/api/live-pulse`).
- **Organizer Studio (`/organizer`)**:
  - Create new sports events with multi-tier pricing and capacity.
  - Update live scores/match status via REST API (`PUT /api/events/<event_id>`) or delete events (`DELETE /api/events/<event_id>`).
  - Broadcast real-time fan alerts to the Amazon SNS topic (`POST /api/sns/publish`).
- **Administrator Console (`/admin`)**:
  - Platform KPIs (revenue, confirmed bookings, seat occupancy %, active users, SNS dispatches).
  - Cloud infrastructure monitor showing active mode, region, DynamoDB table counts, and SNS Topic ARN.
  - Event moderation (Suspend/Restore), user role governance, and full SNS audit logs.

---

## 4. Technology Stack
- **Backend:** Python 3.15, Flask 3.1.3, Werkzeug 3.1.9, Gunicorn 23.0.0
- **AWS SDK:** Boto3 1.45.7 (default credential chain / IAM instance profile)
- **Frontend:** HTML5, CSS3, Vanilla JavaScript (`fetch` REST integration), inline SVG QR codes
- **Database:** Amazon DynamoDB (AWS Mode) / Persistent JSON (`instance/demo_data.json` in Local Demo Mode)
- **Cloud Hosting:** Amazon EC2
- **Access Management:** AWS IAM Roles & Instance Profiles (least privilege)
- **Notifications:** Amazon SNS

---

## 5. Project Folder Structure
```text
sports/
├── app.py                     # Single-file Flask backend, REST APIs, Boto3 & JSON store
├── requirements.txt           # Python dependencies (Flask, Werkzeug, boto3, gunicorn)
├── README.md                  # Complete architecture & AWS deployment documentation
├── iam_policy.json            # Least-privilege AWS IAM policy for DynamoDB & SNS
├── deploy_ec2.sh              # Ubuntu AWS EC2 setup & Gunicorn startup script
├── start_public.bat           # Windows quick launcher for local server + mobile tunnel
├── .gitignore
├── templates/
│   ├── base.html              # Shared responsive navigation & cloud footer
│   ├── index.html             # Login-first portal, registration & 1-tap demo access
│   ├── events.html            # Live & upcoming sports events + SNS stream
│   ├── book.html              # Ticket tier selector & atomic booking form
│   ├── ticket_pass.html       # Scannable digital QR E-Ticket pass
│   ├── my_tickets.html        # Attendee ticket wallet & cancellation controls
│   ├── organizer.html         # Organizer event creation, REST telemetry & SNS studio
│   └── admin.html             # Admin cloud monitor, user roles & moderation console
├── static/
│   ├── css/
│   │   └── style.css          # Responsive dark-stadium sports UI theme
│   ├── js/
│   │   └── script.js          # Booking calculator, live pulse polling & REST API calls
│   └── images/
│       ├── sportsphere-hero.svg
│       └── stadium-badge.svg
└── instance/
    └── demo_data.json         # Persistent local demo storage (auto-seeded)
```

---

## 6. Application Architecture
```mermaid
flowchart LR
    Client["Web & Mobile Browser (HTML5 / CSS3 / JS)"] --> EC2["AWS EC2 (Flask + Gunicorn in app.py)"]
    EC2 --> IAM["IAM Instance Profile (No Hardcoded Keys)"]
    IAM --> DDB[("Amazon DynamoDB\nUsers / Events / Bookings / SNSLogs")]
    IAM --> SNS["Amazon SNS Topic\n(SportSphere-Event-Alerts)"]
```

---

## 7. DynamoDB Table Design & Creation Commands

| Table Name | Partition Key | Key Attributes |
| :--- | :--- | :--- |
| `SportSphere_Users` | `user_id` (String) | `name`, `email`, `phone`, `password_hash`, `role`, `active`, `created_at` |
| `SportSphere_Events` | `event_id` (String) | `title`, `sport`, `venue`, `city`, `event_date`, `event_time`, `status`, `approved`, `live_score`, `tiers` |
| `SportSphere_Bookings` | `booking_id` (String) | `ticket_code`, `event_id`, `user_id`, `tier_id`, `quantity`, `total_amount`, `status`, `booked_at` |
| `SportSphere_SNSLogs` | `message_id` (String) | `topic_arn`, `subject`, `message`, `target_role`, `recipient`, `delivery_status`, `timestamp` |

Create tables via AWS CLI:
```bash
for TABLE_KEY in "SportSphere_Users:user_id" "SportSphere_Events:event_id" "SportSphere_Bookings:booking_id" "SportSphere_SNSLogs:message_id"; do
  TABLE="${TABLE_KEY%%:*}"
  KEY="${TABLE_KEY##*:}"
  aws dynamodb create-table \
    --table-name "$TABLE" \
    --attribute-definitions AttributeName="$KEY",AttributeType=S \
    --key-schema AttributeName="$KEY",KeyType=HASH \
    --billing-mode PAY_PER_REQUEST \
    --region ap-south-1
done
```

---

## 8. IAM Role & Permission Requirements
SportSphere never uses hardcoded AWS access keys. On Amazon EC2, attach an **IAM Role** (Instance Profile) containing the least-privilege policy defined in `iam_policy.json`:
- DynamoDB permissions (`GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `DescribeTable`) scoped exclusively to `SportSphere_*` tables.
- SNS permissions (`Publish`, `GetTopicAttributes`) scoped exclusively to the `SportSphere-Event-Alerts` topic ARN.

---

## 9. Amazon SNS Topic Configuration
Create the SNS topic and subscribe an email or SMS endpoint:
```bash
aws sns create-topic --name SportSphere-Event-Alerts --region ap-south-1
aws sns subscribe \
  --topic-arn arn:aws:sns:ap-south-1:<ACCOUNT_ID>:SportSphere-Event-Alerts \
  --protocol email \
  --notification-endpoint your-email@example.com
```

---

## 10. Local Installation Instructions
```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux/macOS:
# source .venv/bin/activate
pip install -r requirements.txt
```

---

## 11. How to Run the Application (Local Demo Mode)
```bash
python app.py
```
Open `http://127.0.0.1:5000` in your browser. All changes persist automatically to `instance/demo_data.json`.

### Built-In Demo Accounts
| Role | Email | Password |
| :--- | :--- | :--- |
| Attendee | `alex@sportsphere.io` | `Demo@123` |
| Organizer | `maya@sportsphere.io` | `Demo@123` |
| Admin | `admin@sportsphere.io` | `Admin@123` |

---

## 12. AWS EC2 Deployment Steps
1. Launch an **Ubuntu 22.04 / 24.04 EC2** instance (`t3.micro` or higher) and allow inbound TCP port `5000` (or `80` behind Nginx) in the Security Group.
2. Attach an **IAM Instance Profile** with `iam_policy.json`.
3. Create the 4 DynamoDB tables and SNS topic (Sections 7 & 9).
4. Clone the repository and run:
   ```bash
   export STORAGE_MODE=aws
   export AWS_REGION=ap-south-1
   export SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:<ACCOUNT_ID>:SportSphere-Event-Alerts
   bash deploy_ec2.sh
   ```

---

## 13. Environment Variable Configuration
| Variable | Default | Description |
| :--- | :--- | :--- |
| `STORAGE_MODE` | `local` | Set to `aws` on EC2 to enable DynamoDB + SNS |
| `AWS_REGION` | `ap-south-1` | AWS region for DynamoDB and SNS |
| `DYNAMODB_USERS_TABLE` | `SportSphere_Users` | DynamoDB table name for users |
| `DYNAMODB_EVENTS_TABLE` | `SportSphere_Events` | DynamoDB table name for events |
| `DYNAMODB_BOOKINGS_TABLE` | `SportSphere_Bookings` | DynamoDB table name for bookings |
| `DYNAMODB_SNS_LOGS_TABLE` | `SportSphere_SNSLogs` | DynamoDB table name for SNS logs |
| `SNS_TOPIC_ARN` | `arn:aws:sns:...` | Target Amazon SNS Topic ARN |
| `PORT` | `5000` | HTTP server listening port |

---

## 14. Testing Instructions
Run Flask verification or verify via curl:
```bash
curl http://127.0.0.1:5000/api/health
```
Test login-first gating (`GET /` returns `200` with login portal, unauthenticated `GET /events` redirects to `/login`), attendee registration & booking, seat restoration on cancellation, organizer REST CRUD (`POST/PUT/DELETE /api/events`), SNS broadcast simulation (`POST /api/sns/publish`), and persistence in `instance/demo_data.json` across restarts.
