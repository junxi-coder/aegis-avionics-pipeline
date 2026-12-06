import json
import math
import os
import time
import psycopg2
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")

def get_db():
    while True:
        try:
            return psycopg2.connect(
                host="postgres",
                port=5432,
                dbname="avionics_blackbox",
                user="aegis_admin",
                password="mil_spec_zero_trust"
            )
        except Exception:
            time.sleep(2)

def haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2)**2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2)**2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def main():
    conn = get_db()
    conn.autocommit = True
    cur = conn.cursor()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "aegis-ew-processor",
        "auto.offset.reset": "latest"
    })
    consumer.subscribe(["avionics.telemetry", "avionics.quarantine"])

    last_pos = {}  # aircraft_id -> (lat, lon, ts)
    print("[EW-CORE] Subscribed to avionics.telemetry & avionics.quarantine...")

    while True:
        msg = consumer.poll(0.5)
        if msg is None or msg.error():
            continue

        topic = msg.topic()
        data = json.loads(msg.value().decode("utf-8"))

        if topic == "avionics.quarantine":
            ac_id = data.get("aircraft_id", "UNKNOWN-BUS")
            reason = data.get("reason", "BUS_CORRUPTION")
            cur.execute(
                "INSERT INTO ew_alerts (aircraft_id, threat_type, severity, details) VALUES (%s, %s, %s, %s)",
                (ac_id, reason, "CRITICAL", f"Gateway blocked frame: {json.dumps(data)[:180]}")
            )
            continue

        # Valid telemetry frame
        ac_id = data["aircraft_id"]
        mach = data["mach"]
        alt = data["altitude_ft"]
        egt = data["egt_celsius"]
        lat = data["lat"]
        lon = data["lon"]
        ts = data["timestamp"]

        cur.execute(
            """INSERT INTO flight_telemetry (aircraft_id, mach, altitude_ft, egt_celsius, lat, lon, event_ts)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (ac_id, mach, alt, egt, lat, lon, ts)
        )

        # 1. Kinematic GPS Spoofing Check (impossible teleportation jump)
        if ac_id in last_pos:
            prev_lat, prev_lon, prev_ts = last_pos[ac_id]
            dt = max(ts - prev_ts, 0.05)
            dist_km = haversine_km(prev_lat, prev_lon, lat, lon)
            implied_mach = (dist_km / dt) / 0.343
            if implied_mach > 5.0 and dist_km > 5.0:
                cur.execute(
                    "INSERT INTO ew_alerts (aircraft_id, threat_type, severity, details) VALUES (%s, %s, %s, %s)",
                    (ac_id, "GPS_SPOOFING_JUMP", "HIGH", f"Kinematic jump {dist_km:.1f} km in {dt:.2f}s (Implied Mach {implied_mach:.1f})")
                )

        last_pos[ac_id] = (lat, lon, ts)

        # 2. Turbine EGT Thermal Spike Check
        if egt > 980.0:
            cur.execute(
                "INSERT INTO ew_alerts (aircraft_id, threat_type, severity, details) VALUES (%s, %s, %s, %s)",
                (ac_id, "TURBINE_EGT_OVERHEAT", "WARNING", f"Exhaust Gas Temp hit {egt:.1f}°C at Mach {mach:.2f}")
            )

if __name__ == "__main__":
    main()
