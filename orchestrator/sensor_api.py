"""Simulated industrial machines: each call returns one new measurement per machine."""
import random
from datetime import datetime, timezone

from fastapi import FastAPI

app = FastAPI(title="Sensor simulator")


@app.get("/measurements")
def measurements():
    now = datetime.now(timezone.utc).isoformat()
    return [
        {
            "machine_id": f"M{number}",
            "timestamp": now,
            "temperature": round(random.uniform(60, 90), 2),
            "vibration": round(random.uniform(0.1, 1.5), 3),
            "rotational_speed": random.randint(1200, 2000),
        }
        for number in range(1, 6)
    ]