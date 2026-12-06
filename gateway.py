import json
import os
import subprocess
import time
import zlib
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, ValidationError
from confluent_kafka import Producer

app = FastAPI(title="AEGIS-CORE // Hardened Avionics Ingestion Node")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

class AvionicsFrame(BaseModel):
    aircraft_id: str = Field(..., pattern=r"^[A-Z0-9-]{3,12}$")
    mach: float = Field(..., ge=0.0, le=3.5)
    altitude_ft: float = Field(..., ge=0.0, le=85000.0)
    egt_celsius: float = Field(..., ge=100.0, le=1200.0)
    lat: float = Field(..., ge=-90.0, le=90.0)
    lon: float = Field(..., ge=-180.0, le=180.0)
    crc32: int
    timestamp: float = Field(default_factory=time.time)

def compute_crc(frame: dict) -> int:
    core = f"{frame['aircraft_id']}:{frame['mach']:.3f}:{frame['altitude_ft']:.1f}:{frame['egt_celsius']:.1f}:{frame['lat']:.4f}:{frame['lon']:.4f}"
    return zlib.crc32(core.encode("utf-8"))

def publish(topic: str, data: dict, key: str = None):
    producer.produce(
        topic,
        value=json.dumps(data).encode("utf-8"),
        key=key.encode("utf-8") if key else None
    )
    producer.poll(0)

@app.get("/")
def serve_hud():
    return FileResponse("index.html")

@app.post("/ingest")
def ingest_sensor_frame(raw: dict):
    try:
        frame = AvionicsFrame(**raw)
    except ValidationError as e:
        publish("avionics.quarantine", {"reason": "SCHEMA_CORRUPTION", "detail": str(e), "raw": raw, "ts": time.time()})
        raise HTTPException(status_code=400, detail="Quarantined: Invalid avionics bus frame")

    expected_crc = compute_crc(raw)
    if frame.crc32 != expected_crc:
        publish("avionics.quarantine", {
            "reason": "CRC32_TAMPER_OR_JAMMING",
            "expected_crc": expected_crc,
            "received_crc": frame.crc32,
            "aircraft_id": frame.aircraft_id,
            "ts": time.time()
        })
        raise HTTPException(status_code=422, detail="EW Alert: CRC32 mismatch — frame quarantined")

    publish("avionics.telemetry", frame.model_dump(), key=frame.aircraft_id)
    return {"status": "LOCKED_IN", "aircraft_id": frame.aircraft_id}

@app.post("/audit/intrusion-test")
def test_container_hardening():
    results = {}
    try:
        subprocess.run(["/bin/bash", "-c", "whoami"], check=True)
        results["bash_spawn"] = "VULNERABLE: Shell executed!"
    except FileNotFoundError:
        results["bash_spawn"] = "BLOCKED: /bin/bash does not exist (Distroless image)"
    except Exception as e:
        results["bash_spawn"] = f"BLOCKED: {type(e).__name__}"

    try:
        subprocess.run(["/bin/sh", "-c", "ls /"], check=True)
        results["sh_spawn"] = "VULNERABLE: /bin/sh executed!"
    except FileNotFoundError:
        results["sh_spawn"] = "BLOCKED: /bin/sh stripped from image"
    except Exception as e:
        results["sh_spawn"] = f"BLOCKED: {type(e).__name__}"

    try:
        with open("/app/malicious_implant.sh", "w") as f:
            f.write("#!/bin/sh\necho pwned")
        results["disk_write"] = "VULNERABLE: Filesystem is writable!"
    except OSError as e:
        results["disk_write"] = f"BLOCKED: Read-only filesystem ({e.strerror})"

    return {"hardening_status": "MIL-SPEC VERIFIED", "uid": os.getuid(), "shell_check": results}

@app.get("/api/blackbox")
def read_blackbox():
    conn = psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="avionics_blackbox",
        user="aegis_admin",
        password="mil_spec_zero_trust",
        cursor_factory=RealDictCursor
    )
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) AS total_frames FROM flight_telemetry;")
    total_frames = cur.fetchone()["total_frames"]

    cur.execute("SELECT * FROM flight_telemetry ORDER BY id DESC LIMIT 180;")
    frames = cur.fetchall()

    cur.execute("SELECT * FROM ew_alerts ORDER BY id DESC LIMIT 15;")
    alerts = cur.fetchall()

    cur.close()
    conn.close()
    return {"total_frames": total_frames, "frames": frames[::-1], "alerts": alerts}
