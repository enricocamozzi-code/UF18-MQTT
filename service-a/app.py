"""Servizio A UF18: anomaly detection ibrida (Z-Score finestra mobile + IsolationForest) su stream MQTT."""

from __future__ import annotations

import json
import logging
import os
import queue
import signal
import threading
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
if ENV_PATH.exists():
    load_dotenv(dotenv_path=ENV_PATH, override=False)

MQTT_BROKER = os.getenv("MQTT_BROKER", "test.mosquitto.org")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_KEEPALIVE = int(os.getenv("MQTT_KEEPALIVE", "60"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))

TOPIC_RAW = os.getenv("TOPIC_RAW", "enrico/uf18/sensors/raw")
TOPIC_EVENTS = os.getenv("TOPIC_EVENTS", "enrico/uf18/sensors/events")

TRAIN_SAMPLES = int(os.getenv("TRAIN_SAMPLES", "60"))
WINDOW_SIZE = int(os.getenv("WINDOW_SIZE", "30"))
THRESHOLD_K = float(os.getenv("THRESHOLD_K", "3.0"))
IF_N_ESTIMATORS = int(os.getenv("IF_N_ESTIMATORS", "100"))
IF_CONTAMINATION = float(os.getenv("IF_CONTAMINATION", "0.03"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVICE-A] %(levelname)s %(message)s",
)
logger = logging.getLogger("uf18.service_a")


class HybridAnomalyDetector:
    """Detector streaming con regola Z-Score su finestra mobile + IsolationForest."""

    def __init__(
        self,
        train_samples: int,
        window_size: int,
        threshold_k: float,
        n_estimators: int,
        contamination: float,
    ) -> None:
        self.train_samples = train_samples
        self.window_size = window_size
        self.threshold_k = threshold_k
        self.n_estimators = n_estimators
        self.contamination = contamination

        self.active_run_id: str | None = None
        self.temp_window: deque[float] = deque(maxlen=window_size)
        self.vib_window: deque[float] = deque(maxlen=window_size)
        self.last_normal_temp: float | None = None
        self.last_normal_vib: float | None = None
        self.train_buffer: list[list[float]] = []
        self.is_trained: bool = False
        self.scaler: StandardScaler | None = None
        self.model: IsolationForest | None = None
        self.processed_count: int = 0
        self.detected_count: int = 0

    def reset(self, run_id: str) -> None:
        logger.info("Reset stato detector per nuovo run_id=%s", run_id)
        self.active_run_id = run_id
        self.temp_window.clear()
        self.vib_window.clear()
        self.last_normal_temp = None
        self.last_normal_vib = None
        self.train_buffer.clear()
        self.is_trained = False
        self.scaler = None
        self.model = None
        self.processed_count = 0
        self.detected_count = 0

    def process(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        run_id = str(msg.get("run_id", "default"))
        if self.active_run_id != run_id:
            self.reset(run_id)

        temp = float(msg["temperature_c"])
        vib = float(msg["vibration_rms"])
        seq = int(msg["seq"])
        device_id = str(msg.get("device_id", "unknown"))
        ts_utc = str(msg.get("ts_utc", datetime.now(timezone.utc).isoformat()))
        ground_truth = bool(msg.get("ground_truth", False))
        anomaly_type = str(msg.get("anomaly_type", "none"))

        # Delta rispetto all'ultimo campione normale: coerente con la finestra mobile
        # ed evita falsi positivi di coda sul primo campione sano dopo uno spike/shift.
        t_delta = 0.0 if self.last_normal_temp is None else temp - self.last_normal_temp
        v_delta = 0.0 if self.last_normal_vib is None else vib - self.last_normal_vib
        self.processed_count += 1

        if not self.is_trained:
            self.train_buffer.append([temp, vib, t_delta, v_delta])
            self.temp_window.append(temp)
            self.vib_window.append(vib)
            self.last_normal_temp = temp
            self.last_normal_vib = vib

            if len(self.train_buffer) == 1 or len(self.train_buffer) % 20 == 0:
                logger.info(
                    "Raccolta training run_id=%s: %d/%d campioni",
                    run_id,
                    len(self.train_buffer),
                    self.train_samples,
                )

            if len(self.train_buffer) >= self.train_samples:
                x_train = np.asarray(self.train_buffer, dtype=np.float64)
                scaler = StandardScaler()
                x_scaled = scaler.fit_transform(x_train)
                model = IsolationForest(
                    n_estimators=self.n_estimators,
                    contamination=self.contamination,
                    random_state=42,
                )
                model.fit(x_scaled)
                self.scaler = scaler
                self.model = model
                self.is_trained = True

                logger.info(
                    "Modello addestrato su %d campioni (run_id=%s) | "
                    "temp_mean=%.3f temp_std=%.3f | vib_mean=%.4f vib_std=%.4f | "
                    "window=%d k=%.2f n_estimators=%d contamination=%.3f",
                    len(self.train_buffer),
                    run_id,
                    float(np.mean(x_train[:, 0])),
                    float(np.std(x_train[:, 0], ddof=1)),
                    float(np.mean(x_train[:, 1])),
                    float(np.std(x_train[:, 1], ddof=1)),
                    self.window_size,
                    self.threshold_k,
                    self.n_estimators,
                    self.contamination,
                )
            return None

        # Inferenza statistica su finestra mobile (solo campioni normali)
        mean_t = float(np.mean(self.temp_window))
        std_t = float(np.std(self.temp_window, ddof=1)) if len(self.temp_window) > 1 else 0.0
        mean_v = float(np.mean(self.vib_window))
        std_v = float(np.std(self.vib_window, ddof=1)) if len(self.vib_window) > 1 else 0.0

        z_temp = abs(temp - mean_t) / max(std_t, 1e-6)
        z_vib = abs(vib - mean_v) / max(std_v, 1e-6)
        z_max = max(z_temp, z_vib)
        threshold_flag = (z_temp > self.threshold_k) or (z_vib > self.threshold_k)

        # Inferenza ML con IsolationForest su 4 feature standardizzate
        assert self.scaler is not None and self.model is not None
        x_sample = np.array([[temp, vib, t_delta, v_delta]], dtype=np.float64)
        x_scaled = self.scaler.transform(x_sample)
        ml_pred = int(self.model.predict(x_scaled)[0])
        ml_score = float(self.model.decision_function(x_scaled)[0])
        ml_flag = ml_pred == -1

        is_anomaly = threshold_flag or ml_flag

        # La finestra mobile e l'ultimo valore sano si aggiornano SOLO sui campioni normali
        if not is_anomaly:
            self.temp_window.append(temp)
            self.vib_window.append(vib)
            self.last_normal_temp = temp
            self.last_normal_vib = vib
            return None

        self.detected_count += 1
        if threshold_flag and ml_flag:
            detector = "both"
        elif threshold_flag:
            detector = "zscore"
        else:
            detector = "isolation_forest"

        event = {
            "run_id": run_id,
            "device_id": device_id,
            "seq": seq,
            "ts_utc": ts_utc,
            "detected_ts_utc": datetime.now(timezone.utc).isoformat(),
            "temperature_c": round(temp, 3),
            "vibration_rms": round(vib, 4),
            "t_delta": round(t_delta, 4),
            "v_delta": round(v_delta, 5),
            "z_temp": round(z_temp, 3),
            "z_vib": round(z_vib, 3),
            "z_max": round(z_max, 3),
            "ml_score": round(ml_score, 4),
            "threshold_flag": threshold_flag,
            "ml_flag": ml_flag,
            "detector": detector,
            "ground_truth": ground_truth,
            "anomaly_type": anomaly_type,
        }
        return event


def main() -> None:
    stop_event = threading.Event()
    msg_queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=2000)

    def handle_signal(signum: int, _frame: object) -> None:
        logger.info("Ricevuto segnale %s: arresto Servizio A in corso...", signum)
        stop_event.set()
        try:
            msg_queue.put_nowait(None)
        except queue.Full:
            pass

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    detector = HybridAnomalyDetector(
        train_samples=TRAIN_SAMPLES,
        window_size=WINDOW_SIZE,
        threshold_k=THRESHOLD_K,
        n_estimators=IF_N_ESTIMATORS,
        contamination=IF_CONTAMINATION,
    )

    client_id = f"uf18-service-a-{uuid.uuid4().hex[:6]}"
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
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
            logger.error("Connessione MQTT rifiutata: %s", reason_code)
            return
        result, _mid = c.subscribe(TOPIC_RAW, qos=MQTT_QOS)
        logger.info(
            "Connesso a MQTT %s:%d (client_id=%s) | subscribed=%s qos=%d rc=%s",
            MQTT_BROKER,
            MQTT_PORT,
            client_id,
            TOPIC_RAW,
            MQTT_QOS,
            result,
        )

    def on_disconnect(
        _c: mqtt.Client,
        _userdata: object,
        _disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if not stop_event.is_set():
            logger.warning(
                "Disconnessione MQTT (%s). Riconnessione automatica attiva...",
                reason_code,
            )

    def on_message(
        _c: mqtt.Client,
        _userdata: object,
        mqtt_msg: mqtt.MQTTMessage,
    ) -> None:
        try:
            payload = json.loads(mqtt_msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            logger.warning("Payload RAW malformato ignorato: %s", exc)
            return

        if not isinstance(payload, dict) or "temperature_c" not in payload or "vibration_rms" not in payload:
            logger.warning("Payload RAW incompleto ignorato: %s", payload)
            return

        try:
            msg_queue.put_nowait(payload)
        except queue.Full:
            logger.warning("Coda inferenza piena: messaggio seq=%s scartato", payload.get("seq"))

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    def worker() -> None:
        while True:
            try:
                item = msg_queue.get(timeout=0.5)
            except queue.Empty:
                if stop_event.is_set():
                    break
                continue

            if item is None:
                msg_queue.task_done()
                if stop_event.is_set():
                    break
                continue

            try:
                event = detector.process(item)
                if event is not None:
                    info = client.publish(
                        TOPIC_EVENTS,
                        json.dumps(event),
                        qos=MQTT_QOS,
                        retain=False,
                    )
                    if info.rc != mqtt.MQTT_ERR_SUCCESS:
                        logger.warning(
                            "Errore publish evento seq=%d (rc=%s)",
                            event["seq"],
                            info.rc,
                        )
                    logger.info(
                        "ANOMALIA seq=%d detector=%s z_max=%.2f ml_score=%.4f gt=%s (%s) temp=%.3f vib=%.4f",
                        event["seq"],
                        event["detector"],
                        event["z_max"],
                        event["ml_score"],
                        event["ground_truth"],
                        event["anomaly_type"],
                        event["temperature_c"],
                        event["vibration_rms"],
                    )
            except Exception:
                logger.exception("Errore elaborazione messaggio seq=%s", item.get("seq"))
            finally:
                msg_queue.task_done()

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

    worker_thread = threading.Thread(target=worker, name="service-a-detector", daemon=True)
    worker_thread.start()
    client.loop_start()
    logger.info(
        "Servizio A attivo | raw=%s -> events=%s | train=%d window=%d k=%.2f",
        TOPIC_RAW,
        TOPIC_EVENTS,
        TRAIN_SAMPLES,
        WINDOW_SIZE,
        THRESHOLD_K,
    )

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        worker_thread.join(timeout=3.0)
        client.loop_stop()
        client.disconnect()
        logger.info(
            "Arresto Servizio A completato: processati=%d anomalie_rilevate=%d",
            detector.processed_count,
            detector.detected_count,
        )


if __name__ == "__main__":
    main()
