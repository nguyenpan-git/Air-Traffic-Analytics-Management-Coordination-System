#!/bin/bash
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname ATC --email admin@example.com --password "$ADMIN_PASSWORD"
superset init
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --worker-class gthread --threads 8 --timeout 120 "superset.app:create_app()"
