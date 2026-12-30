"""Servizio B UF18: ingestione MQTT su SQLite, API REST FastAPI e micro-dashboard HTML."""

from __future__ import annotations

import json
import logging
import os
import queue
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator

import paho.mqtt.client as mqtt
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

BASE_DIR = Path(__file__).resolve().parent
REPO_ROOT = BASE_DIR.parent
ENV_PATH = REPO_ROOT / ".env"
if ENV_PATH.exists():
    load_dotenv(dotenv_path=ENV_PATH, override=False)

MQTT_BROKER = os.getenv("MQTT_BROKER", "test.mosquitto.org")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_KEEPALIVE = int(os.getenv("MQTT_KEEPALIVE", "60"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))

TOPIC_RAW = os.getenv("TOPIC_RAW", "enrico/uf18/sensors/raw")
TOPIC_EVENTS = os.getenv("TOPIC_EVENTS", "enrico/uf18/sensors/events")
TRAIN_SAMPLES = int(os.getenv("TRAIN_SAMPLES", "60"))

SQLITE_PATH_RAW = os.getenv("SQLITE_PATH", "./data/uf18_aiot.db")
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))

STATIC_DIR = BASE_DIR / "static"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVICE-B] %(levelname)s %(message)s",
)
logger = logging.getLogger("uf18.service_b")


def resolve_sqlite_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if path.is_absolute():
        return path
    if ENV_PATH.exists():
        return (REPO_ROOT / path).resolve()
    return path.resolve()


SQLITE_PATH = resolve_sqlite_path(SQLITE_PATH_RAW)


def parse_iso_utc(value: str | None) -> datetime | None:
    if not value:
        return None
    normalized = value.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def get_db_connection(db_path: Path = SQLITE_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=5.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db(db_path: Path = SQLITE_PATH) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with get_db_connection(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS raw_measurements (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                ts_utc TEXT NOT NULL,
                received_ts_utc TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                vibration_rms REAL NOT NULL,
                ground_truth INTEGER NOT NULL DEFAULT 0,
                anomaly_type TEXT NOT NULL DEFAULT 'none',
                UNIQUE(run_id, seq)
            );

            CREATE INDEX IF NOT EXISTS idx_raw_run_seq
                ON raw_measurements(run_id, seq);

            CREATE TABLE IF NOT EXISTS anomaly_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                ts_utc TEXT NOT NULL,
                detected_ts_utc TEXT NOT NULL,
                received_ts_utc TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                vibration_rms REAL NOT NULL,
                t_delta REAL NOT NULL,
                v_delta REAL NOT NULL,
                z_temp REAL NOT NULL,
                z_vib REAL NOT NULL,
                z_max REAL NOT NULL,
                ml_score REAL NOT NULL,
                threshold_flag INTEGER NOT NULL,
                ml_flag INTEGER NOT NULL,
                detector TEXT NOT NULL,
                ground_truth INTEGER NOT NULL DEFAULT 0,
                anomaly_type TEXT NOT NULL DEFAULT 'none',
                UNIQUE(run_id, seq)
            );

            CREATE INDEX IF NOT EXISTS idx_events_run_seq
                ON anomaly_events(run_id, seq);
            """
        )
        conn.commit()
    logger.info("Database SQLite inizializzato: %s", db_path)


class ServiceState:
    def __init__(self) -> None:
        self.started_at = time.monotonic()
        self.mqtt_connected = False
        self.stop_event = threading.Event()
        self.write_queue: queue.Queue[tuple[str, dict[str, Any], str] | None] = queue.Queue(
            maxsize=5000
        )
        self.writer_thread: threading.Thread | None = None
        self.mqtt_client: mqtt.Client | None = None
        self.client_id = f"uf18-service-b-{uuid.uuid4().hex[:6]}"


state = ServiceState()


def _db_writer_loop() -> None:
    conn = get_db_connection(SQLITE_PATH)
    try:
        while True:
            try:
                item = state.write_queue.get(timeout=0.5)
            except queue.Empty:
                if state.stop_event.is_set():
                    break
                continue

            if item is None:
                state.write_queue.task_done()
                if state.stop_event.is_set() and state.write_queue.empty():
                    break
                continue

            kind, payload, received_ts = item
            try:
                if kind == "raw":
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO raw_measurements (
                            run_id, device_id, seq, ts_utc, received_ts_utc,
                            temperature_c, vibration_rms, ground_truth, anomaly_type
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(payload.get("run_id", "default")),
                            str(payload.get("device_id", "unknown")),
                            int(payload["seq"]),
                            str(payload.get("ts_utc", received_ts)),
                            received_ts,
                            float(payload["temperature_c"]),
                            float(payload["vibration_rms"]),
                            1 if bool(payload.get("ground_truth", False)) else 0,
                            str(payload.get("anomaly_type", "none")),
                        ),
                    )
                elif kind == "event":
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO anomaly_events (
                            run_id, device_id, seq, ts_utc, detected_ts_utc, received_ts_utc,
                            temperature_c, vibration_rms, t_delta, v_delta,
                            z_temp, z_vib, z_max, ml_score,
                            threshold_flag, ml_flag, detector, ground_truth, anomaly_type
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(payload.get("run_id", "default")),
                            str(payload.get("device_id", "unknown")),
                            int(payload["seq"]),
                            str(payload.get("ts_utc", received_ts)),
                            str(payload.get("detected_ts_utc", received_ts)),
                            received_ts,
                            float(payload["temperature_c"]),
                            float(payload["vibration_rms"]),
                            float(payload.get("t_delta", 0.0)),
                            float(payload.get("v_delta", 0.0)),
                            float(payload.get("z_temp", 0.0)),
                            float(payload.get("z_vib", 0.0)),
                            float(payload.get("z_max", 0.0)),
                            float(payload.get("ml_score", 0.0)),
                            1 if bool(payload.get("threshold_flag", False)) else 0,
                            1 if bool(payload.get("ml_flag", False)) else 0,
                            str(payload.get("detector", "unknown")),
                            1 if bool(payload.get("ground_truth", False)) else 0,
                            str(payload.get("anomaly_type", "none")),
                        ),
                    )
                conn.commit()
            except Exception:
                logger.exception("Errore scrittura SQLite (%s seq=%s)", kind, payload.get("seq"))
            finally:
                state.write_queue.task_done()
    finally:
        conn.close()
        logger.info("Writer SQLite terminato.")


def _start_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=state.client_id,
        protocol=mqtt.MQTTv311,
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.max_inflight_messages_set(50)
    client.max_queued_messages_set(1000)

    def on_connect(
        c: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if reason_code.is_failure:
            state.mqtt_connected = False
            logger.error("Connessione MQTT rifiutata: %s", reason_code)
            return
        state.mqtt_connected = True
        c.subscribe([(TOPIC_RAW, MQTT_QOS), (TOPIC_EVENTS, MQTT_QOS)])
        logger.info(
            "Connesso a MQTT %s:%d (client_id=%s) | subscribed=[%s, %s] qos=%d",
            MQTT_BROKER,
            MQTT_PORT,
            state.client_id,
            TOPIC_RAW,
            TOPIC_EVENTS,
            MQTT_QOS,
        )

    def on_disconnect(
        _c: mqtt.Client,
        _userdata: object,
        _disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        state.mqtt_connected = False
        if not state.stop_event.is_set():
            logger.warning(
                "Disconnessione MQTT (%s). Riconnessione automatica attiva...",
                reason_code,
            )

    def on_message(
        _c: mqtt.Client,
        _userdata: object,
        mqtt_msg: mqtt.MQTTMessage,
    ) -> None:
        received_ts = datetime.now(timezone.utc).isoformat()
        try:
            payload = json.loads(mqtt_msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            logger.warning("Payload MQTT malformato su %s: %s", mqtt_msg.topic, exc)
            return

        if not isinstance(payload, dict) or "seq" not in payload:
            logger.warning("Payload MQTT incompleto su %s: %s", mqtt_msg.topic, payload)
            return

        kind = "raw" if mqtt_msg.topic == TOPIC_RAW else "event" if mqtt_msg.topic == TOPIC_EVENTS else None
        if kind is None:
            return

        try:
            state.write_queue.put_nowait((kind, payload, received_ts))
        except queue.Full:
            logger.warning("Coda SQLite piena: messaggio %s seq=%s scartato", kind, payload.get("seq"))

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    backoff = 1.0
    while not state.stop_event.is_set():
        try:
            client.connect(MQTT_BROKER, MQTT_PORT, MQTT_KEEPALIVE)
            break
        except OSError as exc:
            logger.warning(
                "Impossibile connettersi a %s:%d (%s). Nuovo tentativo tra %.1fs",
                MQTT_BROKER,
                MQTT_PORT,
                exc,
                backoff,
            )
            state.stop_event.wait(backoff)
            backoff = min(backoff * 2.0, 15.0)

    client.loop_start()
    return client


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    init_db(SQLITE_PATH)
    state.stop_event.clear()
    state.started_at = time.monotonic()

    state.writer_thread = threading.Thread(
        target=_db_writer_loop, name="service-b-sqlite-writer", daemon=True
    )
    state.writer_thread.start()
    state.mqtt_client = _start_mqtt_client()
    logger.info("Servizio B avviato | API http://%s:%d", API_HOST, API_PORT)

    try:
        yield
    finally:
        logger.info("Arresto Servizio B in corso...")
        state.stop_event.set()
        if state.mqtt_client is not None:
            state.mqtt_client.loop_stop()
            state.mqtt_client.disconnect()
        try:
            state.write_queue.put_nowait(None)
        except queue.Full:
            pass
        if state.writer_thread is not None:
            state.writer_thread.join(timeout=5.0)
        logger.info("Servizio B arrestato.")


app = FastAPI(
    title="UF18 MQTT AIoT — Servizio B",
    description="Persistenza SQLite, metriche di anomaly detection e micro-dashboard in tempo reale.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
def serve_dashboard() -> FileResponse:
    index_path = STATIC_DIR / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="Dashboard non trovata")
    return FileResponse(index_path)


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "mqtt_connected": state.mqtt_connected,
        "broker": MQTT_BROKER,
        "port": MQTT_PORT,
        "topics": {"raw": TOPIC_RAW, "events": TOPIC_EVENTS},
        "sqlite_path": str(SQLITE_PATH),
        "uptime_sec": round(time.monotonic() - state.started_at, 2),
    }


@app.get("/raw")
def get_raw(limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
    with get_db_connection(SQLITE_PATH) as conn:
        rows = conn.execute(
            """
            SELECT id, run_id, device_id, seq, ts_utc, received_ts_utc,
                   temperature_c, vibration_rms, ground_truth, anomaly_type
            FROM raw_measurements
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    items = []
    for row in rows:
        item = dict(row)
        item["ground_truth"] = bool(item["ground_truth"])
        items.append(item)
    return {"count": len(items), "items": items}


@app.get("/events")
def get_events(limit: int = Query(default=30, ge=1, le=500)) -> dict[str, Any]:
    with get_db_connection(SQLITE_PATH) as conn:
        rows = conn.execute(
            """
            SELECT id, run_id, device_id, seq, ts_utc, detected_ts_utc, received_ts_utc,
                   temperature_c, vibration_rms, t_delta, v_delta,
                   z_temp, z_vib, z_max, ml_score,
                   threshold_flag, ml_flag, detector, ground_truth, anomaly_type
            FROM anomaly_events
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    items = []
    for row in rows:
        item = dict(row)
        item["threshold_flag"] = bool(item["threshold_flag"])
        item["ml_flag"] = bool(item["ml_flag"])
        item["ground_truth"] = bool(item["ground_truth"])
        items.append(item)
    return {"count": len(items), "items": items}


@app.get("/stats")
def get_stats(run_id: str | None = Query(default=None)) -> dict[str, Any]:
    with get_db_connection(SQLITE_PATH) as conn:
        total_raw_all_runs = int(
            conn.execute("SELECT COUNT(*) FROM raw_measurements").fetchone()[0]
        )

        active_run_id = run_id
        if active_run_id is None:
            latest = conn.execute(
                "SELECT run_id FROM raw_measurements ORDER BY id DESC LIMIT 1"
            ).fetchone()
            active_run_id = latest["run_id"] if latest is not None else None

        if active_run_id is None:
            return {
                "run_id": None,
                "phase": "waiting",
                "train_samples": TRAIN_SAMPLES,
                "mqtt_connected": state.mqtt_connected,
                "total_raw": 0,
                "total_raw_all_runs": total_raw_all_runs,
                "expected_raw": 0,
                "first_seq": None,
                "last_seq": None,
                "lost_messages": 0,
                "loss_pct": 0.0,
                "throughput_hz": 0.0,
                "total_events": 0,
                "detector_breakdown": {
                    "zscore": 0,
                    "isolation_forest": 0,
                    "both": 0,
                },
                "tp": 0,
                "fp": 0,
                "fn": 0,
                "tn": 0,
                "precision": 0.0,
                "recall": 0.0,
                "f1_score": 0.0,
                "avg_detection_latency_ms": None,
            }

        raw_agg = conn.execute(
            """
            SELECT COUNT(*) AS total_raw,
                   MIN(seq) AS min_seq,
                   MAX(seq) AS max_seq,
                   MIN(ts_utc) AS first_ts,
                   MAX(ts_utc) AS last_ts,
                   MIN(received_ts_utc) AS first_rx_ts,
                   MAX(received_ts_utc) AS last_rx_ts
            FROM raw_measurements
            WHERE run_id = ?
            """,
            (active_run_id,),
        ).fetchone()

        total_raw = int(raw_agg["total_raw"])
        min_seq = int(raw_agg["min_seq"]) if raw_agg["min_seq"] is not None else None
        max_seq = int(raw_agg["max_seq"]) if raw_agg["max_seq"] is not None else None
        expected_raw = (max_seq - min_seq + 1) if (min_seq is not None and max_seq is not None) else 0
        lost_messages = max(0, expected_raw - total_raw)
        loss_pct = round((lost_messages / expected_raw) * 100.0, 3) if expected_raw > 0 else 0.0

        throughput_hz = 0.0
        t_start = parse_iso_utc(raw_agg["first_ts"]) or parse_iso_utc(raw_agg["first_rx_ts"])
        t_end = parse_iso_utc(raw_agg["last_ts"]) or parse_iso_utc(raw_agg["last_rx_ts"])
        if t_start is not None and t_end is not None and total_raw > 1:
            elapsed = (t_end - t_start).total_seconds()
            if elapsed > 0:
                throughput_hz = round((total_raw - 1) / elapsed, 2)

        events_rows = conn.execute(
            """
            SELECT detector, ts_utc, detected_ts_utc
            FROM anomaly_events
            WHERE run_id = ?
            """,
            (active_run_id,),
        ).fetchall()

        total_events = len(events_rows)
        detector_breakdown = {"zscore": 0, "isolation_forest": 0, "both": 0}
        latencies_ms: list[float] = []
        for ev in events_rows:
            det = str(ev["detector"])
            if det in detector_breakdown:
                detector_breakdown[det] += 1
            else:
                detector_breakdown[det] = 1
            ts_orig = parse_iso_utc(ev["ts_utc"])
            ts_det = parse_iso_utc(ev["detected_ts_utc"])
            if ts_orig is not None and ts_det is not None:
                diff_ms = (ts_det - ts_orig).total_seconds() * 1000.0
                if diff_ms >= 0:
                    latencies_ms.append(diff_ms)

        avg_latency_ms = (
            round(sum(latencies_ms) / len(latencies_ms), 2) if latencies_ms else None
        )

        cm = conn.execute(
            """
            SELECT
                SUM(CASE WHEN r.ground_truth = 1 AND e.id IS NOT NULL THEN 1 ELSE 0 END) AS tp,
                SUM(CASE WHEN r.ground_truth = 0 AND e.id IS NOT NULL THEN 1 ELSE 0 END) AS fp,
                SUM(CASE WHEN r.ground_truth = 1 AND e.id IS NULL THEN 1 ELSE 0 END) AS fn,
                SUM(CASE WHEN r.ground_truth = 0 AND e.id IS NULL THEN 1 ELSE 0 END) AS tn
            FROM raw_measurements r
            LEFT JOIN anomaly_events e
              ON r.run_id = e.run_id AND r.seq = e.seq
            WHERE r.run_id = ?
            """,
            (active_run_id,),
        ).fetchone()

        tp = int(cm["tp"] or 0)
        fp = int(cm["fp"] or 0)
        fn = int(cm["fn"] or 0)
        tn = int(cm["tn"] or 0)

        precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
        recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
        f1_score = (
            round(2.0 * precision * recall / (precision + recall), 4)
            if (precision + recall) > 0
            else 0.0
        )

        if total_raw == 0:
            phase = "waiting"
        elif total_raw < TRAIN_SAMPLES:
            phase = "training"
        else:
            phase = "monitoring"

        return {
            "run_id": active_run_id,
            "phase": phase,
            "train_samples": TRAIN_SAMPLES,
            "mqtt_connected": state.mqtt_connected,
            "total_raw": total_raw,
            "total_raw_all_runs": total_raw_all_runs,
            "expected_raw": expected_raw,
            "first_seq": min_seq,
            "last_seq": max_seq,
            "lost_messages": lost_messages,
            "loss_pct": loss_pct,
            "throughput_hz": throughput_hz,
            "total_events": total_events,
            "detector_breakdown": detector_breakdown,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "precision": precision,
            "recall": recall,
            "f1_score": f1_score,
            "avg_detection_latency_ms": avg_latency_ms,
        }


if __name__ == "__main__":
    uvicorn.run(app, host=API_HOST, port=API_PORT)
