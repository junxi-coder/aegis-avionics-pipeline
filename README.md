# AEGIS-CORE // Mil-Spec Avionics Telemetry & Zero-Trust Pipeline

A defense-grade, immutable avionics telemetry and Electronic Warfare (EW) anomaly detection pipeline featuring **Shell-less Distroless Containers (`no /bin/bash`)**, **Read-Only Root Filesystems**, **CRC32 Bus Integrity Checks**, **Partition-Keyed Apache Kafka (KRaft)**, **Kinematic GPS Spoofing Detection**, and a **60 FPS Multi-Aircraft Tactical HUD**.

---

## Architecture Overview

```text
[ 3-Jet Squadron Simulator ] (VIPER-01, REAPER-02, GHOST-03)
             │  (MIL-STD Avionics Frames + CRC32 Checksum)
             ▼
[ Hardened Distroless Gateway ] (gcr.io/distroless/python3, UID 65532, read_only: true)
   ├── Bad Schema / CRC32 Mismatch ──► [ Kafka Topic: avionics.quarantine ]
   └── Verified Frame (Keyed by ID) ─► [ Kafka Topic: avionics.telemetry ]
                                                   │
                                                   ▼
                               [ Hardened Distroless EW Processor ]
                                (Haversine GPS Spoof & EGT Detector)
                                                   │
                                  ┌────────────────┴────────────────┐
                                  ▼                                 ▼
                   [ Postgres: flight_telemetry ]        [ Postgres: ew_alerts ]
                                  │                                 │
                                  └────────────────┬────────────────┘
                                                   ▼
                                   [ 60 FPS Tactical Avionics HUD ]
```

### Defense-in-Depth Security & Engineering Highlights
1. **Immutable Distroless Runtime (`no /bin/bash`, `no /bin/sh`):** Both the ingestion gateway and EW stream processor are built on `gcr.io/distroless/python3-debian12:nonroot` (UID `65532`), stripping out all shells, package managers, and utilities.
2. **Read-Only Filesystem & Dropped Capabilities:** Containers run with `read_only: true`, `cap_drop: [ALL]`, and `no-new-privileges:true`—blocking runtime payload implants even if an application vulnerability were discovered.
3. **Bus Frame Integrity & Quarantine:** Validates CRC32 checksums and strict kinematic bounds before publishing to Kafka (`avionics.telemetry`), isolating jammed or tampered frames into `avionics.quarantine`.
4. **Electronic Warfare & Kinematic Spoofing Detection:** Computes real-time Haversine velocity between consecutive coordinates per aircraft (`implied_mach > 5.0` → `GPS_SPOOFING_JUMP`) alongside turbine Exhaust Gas Temperature (`EGT > 980°C`) alerts.
5. **60 FPS Multi-Aircraft Tactical HUD:** Zero-dependency HTML5 Canvas radar sweep and dual-trace oscilloscopes with live target-lock switching and built-in red-team/container breakout audit tools.

---

## Quick Start

### 1. Build & Launch Hardened Containers
```bash
docker compose up -d --build
```

### 2. Start the 3-Aircraft Squadron Telemetry Simulator
```bash
python3 sensor_sim.py
```

Open **`http://localhost:8000`** to monitor live multi-aircraft radar tracks, inject EW spoofing/jamming attacks, and run the live container breakout audit.
