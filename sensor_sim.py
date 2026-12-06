import math
import time
import urllib.request
import json
import zlib

URL = "http://localhost:8000/ingest"

def compute_crc(f):
    core = f"{f['aircraft_id']}:{f['mach']:.3f}:{f['altitude_ft']:.1f}:{f['egt_celsius']:.1f}:{f['lat']:.4f}:{f['lon']:.4f}"
    return zlib.crc32(core.encode("utf-8"))

fleet = [
    {"id": "VIPER-01",  "lat": 1.4491, "lon": 103.8185, "base_mach": 1.48, "base_alt": 42000, "base_egt": 745, "phase": 0.0, "speed": 0.0009},
    {"id": "REAPER-02", "lat": 1.4250, "lon": 103.8550, "base_mach": 1.82, "base_alt": 48500, "base_egt": 820, "phase": 2.1, "speed": 0.0012},
    {"id": "GHOST-03",  "lat": 1.4680, "lon": 103.7850, "base_mach": 1.15, "base_alt": 35000, "base_egt": 690, "phase": 4.2, "speed": 0.0007},
]

t = 0.0
print("[BUS-SIM] Streaming 3-aircraft squadron telemetry (VIPER-01, REAPER-02, GHOST-03)...")

while True:
    t += 0.25
    for ac in fleet:
        ang = t * 0.14 + ac["phase"]
        ac["lat"] = round(ac["lat"] + ac["speed"] * math.cos(ang), 4)
        ac["lon"] = round(ac["lon"] + ac["speed"] * math.sin(ang), 4)
        frame = {
            "aircraft_id": ac["id"],
            "mach": round(ac["base_mach"] + 0.14 * math.sin(t * 0.4 + ac["phase"]), 3),
            "altitude_ft": round(ac["base_alt"] + 750 * math.sin(t * 0.25 + ac["phase"]), 1),
            "egt_celsius": round(ac["base_egt"] + 40 * math.cos(t * 0.5 + ac["phase"]), 1),
            "lat": ac["lat"],
            "lon": ac["lon"],
        }
        frame["crc32"] = compute_crc(frame)
        req = urllib.request.Request(URL, data=json.dumps(frame).encode(), headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=2)
        except Exception:
            pass
    time.sleep(0.25)
