from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from datetime import datetime, timezone
from pathlib import Path

app = FastAPI(title="Streetlight Maintenance System")

alerts = []
seen_events = set()


class FailureAlert(BaseModel):
    event_id: str
    event: str
    failed_node: int
    detected_by: int
    failure_type: str
    missed_heartbeats: int
    status: str


@app.post("/api/alerts")
def receive_alert(alert: FailureAlert):

    if alert.failed_node not in (1, 2, 3):
        raise HTTPException(400, "Invalid failed node")

    if alert.detected_by not in (1, 2, 3):
        raise HTTPException(400, "Invalid detecting node")

    if alert.failed_node == alert.detected_by:
        raise HTTPException(400, "Invalid failure report")

    if alert.event_id not in seen_events:

        record = alert.model_dump()

        record["timestamp"] = datetime.now(
            timezone.utc
        ).isoformat()

        alerts.append(record)
        seen_events.add(alert.event_id)

        print("New maintenance alert:", record)

    return {"message": "Alert received"}


@app.get("/api/alerts")
def get_alerts():
    return alerts


@app.post("/api/alerts/{event_id}/resolve")
def resolve_alert(event_id: str):

    for alert in alerts:

        if alert["event_id"] == event_id:

            alert["status"] = "RESOLVED"

            return {"message": "Alert resolved"}

    raise HTTPException(404, "Alert not found")


@app.get("/", response_class=HTMLResponse)
def dashboard():
    html_file = Path(__file__).with_name("index.html")
    return html_file.read_text(encoding="utf-8")
