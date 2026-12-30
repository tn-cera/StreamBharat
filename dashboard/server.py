"""Read-only dashboard. Serve through Gunicorn on the Docker network."""
import os
from contextlib import closing
from pathlib import Path

import psycopg2
from flask import Flask, Response, jsonify, send_file

from dashboard.export import snapshot

app = Flask(__name__, static_folder=None)
root = Path(__file__).parent


def connect():
    return psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=3,
                            options="-c statement_timeout=3500")


@app.after_request
def no_cache(response):
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/")
def home():
    return (root / "StreamBharat.html").read_text().replace(
        '<html lang="en">', '<html lang="en" data-source="postgres">')


@app.get("/live.js")
def script():
    return send_file(root / "live.js")


@app.errorhandler(psycopg2.Error)
def unavailable(error):
    return jsonify(error="Waiting for PostgreSQL data"), 503


@app.get("/api/dashboard")
def history():
    return Response(snapshot(connect), mimetype="application/json")


@app.get("/api/live")
def live():
    with closing(connect()) as db, db.cursor() as c:
        c.execute("""SELECT payload, extract(epoch from now()-saved_at)
                     FROM sb_live WHERE saved_at > now()-interval '2 minutes'
                     ORDER BY saved_at DESC LIMIT 24""")
        data = c.fetchall()
    if not data or data[0][1] > 16:
        return jsonify(error="No recent Kafka events"), 503
    return jsonify(rows=[d[0] for d in reversed(data)], mode="Kafka · PostgreSQL",
                   lag=data[0][0]["lag"], streaming=True)
