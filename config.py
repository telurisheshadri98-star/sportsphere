import os
import secrets


class Config:
    """Application configuration for SportSphere (AWS EC2 / DynamoDB / SNS & local fallback)."""

    APP_NAME = "SportSphere"
    SECRET_KEY = os.environ.get("SPORTSPHERE_SECRET_KEY") or secrets.token_hex(32)

    # AWS Cloud Configuration (set AWS_MODE=live + credentials on EC2)
    AWS_MODE = os.environ.get("AWS_MODE", "sandbox").lower()  # "live" or "sandbox"
    AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
    DYNAMODB_PREFIX = os.environ.get("DYNAMODB_PREFIX", "SportSphere_")
    SNS_TOPIC_ARN = os.environ.get(
        "SNS_TOPIC_ARN",
        "arn:aws:sns:ap-south-1:123456789012:SportSphere-Event-Alerts",
    )

    # Local fallback SQLite DB (emulates DynamoDB tables when AWS_MODE != live)
    BASE_DIR = os.path.abspath(os.path.dirname(__file__))
    LOCAL_DB_PATH = os.environ.get(
        "LOCAL_DB_PATH", os.path.join(BASE_DIR, "sportsphere.db")
    )

    HOST = os.environ.get("HOST", "0.0.0.0")
    PORT = int(os.environ.get("PORT", 5000))
