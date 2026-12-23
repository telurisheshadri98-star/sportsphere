#!/usr/bin/env bash
set -euo pipefail

sudo apt-get update -y
sudo apt-get install -y python3 python3-venv python3-pip

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

export AWS_MODE="${AWS_MODE:-live}"
export AWS_REGION="${AWS_REGION:-ap-south-1}"
export HOST="0.0.0.0"
export PORT="${PORT:-5000}"

echo "Starting SportSphere on Gunicorn (port $PORT)..."
exec gunicorn -w 4 -b "0.0.0.0:$PORT" app:app
