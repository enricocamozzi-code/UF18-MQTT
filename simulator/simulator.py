"""Simulatore IoT UF18: genera stream temperature_c e vibration_rms su MQTT con anomalie controllate."""

from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
if ENV_PATH.exists():
    load_dotenv(dotenv_path=ENV_PATH, override=False)

MQTT_BROKER = os.getenv("MQTT_BROKER", "test.mosquitto.org")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_KEEPALIVE = int(os.getenv("MQTT_KEEPALIVE", "60"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))

TOPIC_RAW = os.getenv("TOPIC_RAW", "enrico/uf18/sensors/raw")
DEVICE_ID = os.getenv("DEVICE_ID", "motor-line-01")

SIM_RATE_HZ = float(os.getenv("SIM_RATE_HZ", "6"))
TRAIN_SAMPLES = int(os.getenv("TRAIN_SAMPLES", "60"))
SPIKE_PROB = float(os.getenv("SPIKE_PROB", "0.02"))
SHIFT_PROB = float(os.getenv("SHIFT_PROB", "0.01"))
SHIFT_DURATION = int(os.getenv("SHIFT_DURATION", "20"))
RANDOM_SEED_RAW = os.getenv("RANDOM_SEED", "").strip()
STARTUP_DELAY_SEC = float(os.getenv("STARTUP_DELAY_SEC", "0"))

LOG_EVERY_N = 30
MAX_PUBLISH_RETRIES = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SIMULATOR] %(levelname)s %(message)s",
)
logger = logging.getLogger("uf18.simulator")


def build_rng(seed_raw: str) -> random.Random:
    """Inizializza un PRNG dedicato opzionalmente deterministico."""
    if seed_raw == "":
        return random.Random()
    return random.Random(int(seed_raw))


def main() -> None:
    if SIM_RATE_HZ <= 0:
        raise ValueError(f"SIM_RATE_HZ deve essere > 0 (ricevuto {SIM_RATE_HZ})")

    stop_event = threading.Event()
    connected_event = threading.Event()

    def handle_signal(signum: int, _frame: object) -> None:
        logger.info("Ricevuto segnale %s: arresto simulatore in corso...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    run_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    client_id = f"uf18-sim-{uuid.uuid4().hex[:6]}"
    rng = build_rng(RANDOM_SEED_RAW)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=mqtt.MQTTv311,
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.max_inflight_messages_set(50)
    client.max_queued_messages_set(1000)

    def on_connect(
        _client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if reason_code.is_failure:
            logger.error("Connessione MQTT rifiutata: %s", reason_code)
            connected_event.clear()
            return
        logger.info(
            "Connesso a MQTT %s:%d (client_id=%s, topic=%s, qos=%d)",
            MQTT_BROKER,
            MQTT_PORT,
            client_id,
            TOPIC_RAW,
            MQTT_QOS,
        )
        connected_event.set()

    def on_disconnect(
        _client: mqtt.Client,
        _userdata: object,
        _disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        connected_event.clear()
        if not stop_event.is_set():
            logger.warning(
                "Disconnessione MQTT (%s). Riconnessione automatica attiva...",
                reason_code,
            )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    if STARTUP_DELAY_SEC > 0:
        logger.info("Attesa avvio STARTUP_DELAY_SEC=%.1fs", STARTUP_DELAY_SEC)
        stop_event.wait(STARTUP_DELAY_SEC)
        if stop_event.is_set():
            return

    # Retry loop con backoff esponenziale per la connessione iniziale
    backoff = 1.0
    while not stop_event.is_set():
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
            stop_event.wait(backoff)
            backoff = min(backoff * 2.0, 15.0)

    if stop_event.is_set():
        return

    client.loop_start()
    logger.info(
        "Avvio run_id=%s | rate=%.2f Hz | train_samples=%d | spike_prob=%.3f | shift_prob=%.3f (durata=%d) | seed=%s",
        run_id,
        SIM_RATE_HZ,
        TRAIN_SAMPLES,
        SPIKE_PROB,
        SHIFT_PROB,
        SHIFT_DURATION,
        RANDOM_SEED_RAW or "random",
    )

    # Attesa connessione effettiva prima di inviare seq=1
    while not connected_event.wait(timeout=1.0):
        if stop_event.is_set():
            client.loop_stop()
            client.disconnect()
            return
        logger.info("In attesa della connessione al broker MQTT...")

    seq = 0
    shift_remaining = 0
    sent_count = 0
    anomaly_count = 0
    publish_errors = 0

    period = 1.0 / SIM_RATE_HZ
    next_tick = time.monotonic()

    try:
        while not stop_event.is_set():
            seq += 1

            # Ciclo stazionario breve (30 campioni): 60 campioni coprono 2 cicli completi
            phase = 2.0 * math.pi * (seq % 30) / 30.0
            temp = 45.0 + 0.25 * math.sin(phase) + rng.gauss(0.0, 0.35)
            vib = max(0.01, 0.15 + 0.005 * math.sin(phase) + rng.gauss(0.0, 0.015))

            ground_truth = False
            anomaly_type = "none"

            if seq > TRAIN_SAMPLES:
                if shift_remaining > 0:
                    temp += 4.5
                    vib += 0.12
                    ground_truth = True
                    anomaly_type = "shift"
                    shift_remaining -= 1
                else:
                    u = rng.random()
                    if u < SHIFT_PROB:
                        shift_remaining = max(0, SHIFT_DURATION - 1)
                        temp += 4.5
                        vib += 0.12
                        ground_truth = True
                        anomaly_type = "shift"
                    elif u < SHIFT_PROB + SPIKE_PROB:
                        sign = rng.choice([-1, 1])
                        temp += sign * rng.uniform(3.5, 6.0)
                        vib = max(0.01, vib + rng.uniform(0.10, 0.20))
                        ground_truth = True
                        anomaly_type = "spike"

            payload = {
                "run_id": run_id,
                "device_id": DEVICE_ID,
                "seq": seq,
                "ts_utc": datetime.now(timezone.utc).isoformat(),
                "temperature_c": round(temp, 3),
                "vibration_rms": round(vib, 4),
                "ground_truth": ground_truth,
                "anomaly_type": anomaly_type,
            }
            payload_json = json.dumps(payload)

            published = False
            for attempt in range(1, MAX_PUBLISH_RETRIES + 1):
                if stop_event.is_set():
                    break
                if not connected_event.is_set():
                    connected_event.wait(timeout=1.5)
                info = client.publish(TOPIC_RAW, payload_json, qos=MQTT_QOS, retain=False)
                if info.rc == mqtt.MQTT_ERR_SUCCESS:
                    published = True
                    sent_count += 1
                    break
                publish_errors += 1
                logger.warning(
                    "Errore publish seq=%d (tentativo %d/%d, rc=%s)",
                    seq,
                    attempt,
                    MAX_PUBLISH_RETRIES,
                    info.rc,
                )
                stop_event.wait(0.25 * attempt)

            if ground_truth:
                anomaly_count += 1
                logger.info(
                    "Anomalia iniettata seq=%d tipo=%s temp=%.3f°C vib=%.4fg (published=%s)",
                    seq,
                    anomaly_type,
                    payload["temperature_c"],
                    payload["vibration_rms"],
                    published,
                )
            elif seq % LOG_EVERY_N == 0 or seq == TRAIN_SAMPLES:
                logger.info(
                    "Stato stream: seq=%d sent=%d anomalie=%d errori_pub=%d phase=%s",
                    seq,
                    sent_count,
                    anomaly_count,
                    publish_errors,
                    "training" if seq <= TRAIN_SAMPLES else "monitoring",
                )

            next_tick += period
            now = time.monotonic()
            sleep_for = next_tick - now
            if sleep_for > 0:
                stop_event.wait(sleep_for)
            elif now - next_tick > 1.0:
                # Reset del clock in caso di sospensione/ritardo > 1s
                next_tick = now
    finally:
        logger.info(
            "Arresto run_id=%s: inviati=%d anomalie=%d errori_pub=%d",
            run_id,
            sent_count,
            anomaly_count,
            publish_errors,
        )
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
