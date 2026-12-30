# UF18 — Pipeline MQTT AIoT per Anomaly Detection in Tempo Reale

Progetto end-to-end di **Industrial AIoT** realizzato per la prova **UF18 (MQTT)**. La pipeline acquisisce telemetria multi-sensore ad alta frequenza, esegue anomaly detection ibrida (statistica + Machine Learning) in streaming su MQTT, persiste i dati in modo idempotente su SQLite ed espone API REST e dashboard HTML in tempo reale.

---

## Architettura End-to-End

```mermaid
flowchart LR
    SIM["Simulatore IoT\n(temperature_c, vibration_rms @ 6 Hz)"]
    BRK["Broker MQTT\ntest.mosquitto.org / Mosquitto Docker"]
    SVCA["Servizio A — ML & Rules\n(Z-Score window=30 + IsolationForest)"]
    SVCB["Servizio B — Persistence & API\n(SQLite WAL + FastAPI + Dashboard)"]

    SIM -->|"QoS 1 · enrico/uf18/sensors/raw"| BRK
    BRK -->|"Subscribe RAW"| SVCA
    SVCA -->|"QoS 1 · enrico/uf18/sensors/events"| BRK
    BRK -->|"Subscribe RAW + EVENTS"| SVCB
    SVCB -->|"HTTP :8000 · / · /stats · /raw · /events"| USER["Operatore / Browser"]
```

Flusso dati:
**Simulatore** &rarr; **Broker MQTT** &rarr; **Servizio A (ML)** &rarr; **Broker MQTT** &rarr; **Servizio B (SQLite + FastAPI + Dashboard HTML)**.

---

## Struttura del progetto

```text
uf18-mqtt-aiot/
├── .env                          # Configurazione pronta per test.mosquitto.org
├── .env.example                  # Template dei contratti condivisi
├── .gitignore
├── docker-compose.yml            # Stack locale con broker Mosquitto (MQTT_BROKER=mosquitto)
├── mosquitto/
│   └── mosquitto.conf            # Configurazione Eclipse Mosquitto 2
├── simulator/
│   ├── simulator.py              # Generatore stream sensoriale + iniezione anomalie
│   ├── requirements.txt
│   └── Dockerfile
├── service-a/
│   ├── app.py                    # Detector ibrido Z-Score + IsolationForest
│   ├── requirements.txt
│   └── Dockerfile
├── service-b/
│   ├── app.py                    # Subscriber MQTT, SQLite WAL, FastAPI REST
│   ├── requirements.txt
│   ├── Dockerfile
│   └── static/
│       └── index.html            # Dashboard live (auto-refresh 2s, sparkline SVG)
├── README.md
└── PRESENTAZIONE_8_SLIDE.md      # Scaletta completa degli 8 capitoli
```

---

## Contratti MQTT & Payload JSON

| Parametro | Default `.env` | Override `docker-compose.yml` |
| --- | --- | --- |
| `MQTT_BROKER` | `test.mosquitto.org` | `mosquitto` |
| `MQTT_PORT` | `1883` | `1883` |
| `MQTT_QOS` | `1` (at-least-once, `retain=False`) | `1` |
| `TOPIC_RAW` | `enrico/uf18/sensors/raw` | ereditato |
| `TOPIC_EVENTS` | `enrico/uf18/sensors/events` | ereditato |
| `SIM_RATE_HZ` | `6` (>= 5 msg/s) | ereditato |

Tutti i client generano un `client_id` univoco con suffisso casuale per evitare collisioni di sessione sul broker pubblico `test.mosquitto.org`, usano `paho-mqtt` v2 (`CallbackAPIVersion.VERSION2`), reconnect automatico con backoff e sottoscrizione ripetuta in `on_connect`.

### Payload `enrico/uf18/sensors/raw`

```json
{
  "run_id": "20261230T213500Z-a1b2c3",
  "device_id": "motor-line-01",
  "seq": 93,
  "ts_utc": "2026-12-30T21:35:15.502143+00:00",
  "temperature_c": 49.842,
  "vibration_rms": 0.2891,
  "ground_truth": true,
  "anomaly_type": "spike"
}
```

### Payload `enrico/uf18/sensors/events`

```json
{
  "run_id": "20261230T213500Z-a1b2c3",
  "device_id": "motor-line-01",
  "seq": 93,
  "ts_utc": "2026-12-30T21:35:15.502143+00:00",
  "detected_ts_utc": "2026-12-30T21:35:15.591204+00:00",
  "temperature_c": 49.842,
  "vibration_rms": 0.2891,
  "t_delta": 4.912,
  "v_delta": 0.1412,
  "z_temp": 12.143,
  "z_vib": 9.812,
  "z_max": 12.143,
  "ml_score": -0.1842,
  "threshold_flag": true,
  "ml_flag": true,
  "detector": "both",
  "ground_truth": true,
  "anomaly_type": "spike"
}
```

---

## Dettaglio Tecnico: Simulatore & Anomaly Detection

### Simulatore (`simulator/simulator.py`)
- Due segnali stazionari con ciclo operativo breve (30 campioni) così che `TRAIN_SAMPLES=60` copra **2 cicli completi**:
  - `temperature_c`: baseline 45.0 °C ± 0.25 sinusoide + rumore gaussiano (`σ=0.35`).
  - `vibration_rms`: baseline 0.15 g ± 0.005 sinusoide + rumore gaussiano (`σ=0.015`).
- Pacing tramite `time.monotonic()` a `SIM_RATE_HZ=6` Hz.
- Dopo `TRAIN_SAMPLES=60` campioni normali, inietta:
  - **spike** (probabilità `SPIKE_PROB=0.02`): picco istantaneo su temperatura (`±3.5..6.0 °C`) e vibrazione (`+0.10..0.20 g`).
  - **shift** (probabilità `SHIFT_PROB=0.01`, durata `SHIFT_DURATION=20`): deriva prolungata (`+4.5 °C`, `+0.12 g`).
- `RANDOM_SEED=13` garantisce riproducibilità nella demo (rimuovere/svuotare il valore in `.env` per run stocastici).

### Servizio A (`service-a/app.py`)
Pipeline ibrida su coda FIFO + worker thread dedicato (disaccoppiato dal loop di rete MQTT per non bloccare keepalive e `PUBACK`):
1. **Regola statistica obbligatoria**: finestra mobile `deque(maxlen=30)` separata per temperatura e vibrazione, calcolo z-score (`THRESHOLD_K=3.0`).
2. **Modello ML**: `StandardScaler` + `IsolationForest(n_estimators=100, contamination=0.03, random_state=42)` su **4 feature**:
   - `temperature_c`
   - `vibration_rms`
   - `t_delta` (variazione rispetto all'ultimo campione normale)
   - `v_delta` (variazione rispetto all'ultimo campione normale)
3. **Training iniziale**: primi `TRAIN_SAMPLES=60` campioni normali (passando array `numpy` puri per evitare warning sui feature names).
4. **Decision Rule (OR logico)**: `is_anomaly = threshold_flag or ml_flag`. Il campo `detector` riporta `"zscore"`, `"isolation_forest"` oppure `"both"`.
5. **Prevenzione avvelenamento della baseline**: sia la finestra mobile sia i valori di riferimento `last_normal_*` vengono aggiornati **solo sui campioni normali**. Questo evita sia l'assorbimento graduale dello shift sia i falsi positivi di coda al termine di uno spike/shift.
6. **Multi-run automatico**: al cambio di `run_id` il detector esegue automaticamente il reset dello stato e ri-addestra sul nuovo stream.

### Servizio B (`service-b/app.py`)
- SQLite in modalità **WAL** (`journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=5000`) con vincolo `UNIQUE(run_id, seq)` e `INSERT OR IGNORE` (idempotente rispetto a ritrasmissioni QoS 1).
- Tabelle: `raw_measurements` e `anomaly_events` (con indici su `(run_id, seq)`).
- Calcolo confusion matrix (`TP`, `FP`, `FN`, `TN`), `Precision`, `Recall`, `F1-Score`, perdita % e latenza media di rilevamento tramite `LEFT JOIN` SQL tra `raw_measurements` e `anomaly_events`.
- Micro-dashboard HTML su `/` (Vanilla HTML/CSS/JS, zero CDN esterni, grafici sparkline SVG inline, refresh ogni 2 secondi).

---

## Avvio rapido — Locale (senza Docker, broker pubblico `test.mosquitto.org`)

```bash
# 1. Crea ambiente virtuale e installa dipendenze
uv venv .venv
uv pip install --python .venv/bin/python \
  -r simulator/requirements.txt \
  -r service-a/requirements.txt \
  -r service-b/requirements.txt

# 2. Avvia in 3 terminali separati (ordine consigliato)
.venv/bin/python service-b/app.py
.venv/bin/python service-a/app.py
.venv/bin/python simulator/simulator.py
```

Apri poi `http://127.0.0.1:8000` nel browser.

> **Nota troubleshooting broker pubblico**: `.env` usa `MQTT_BROKER=test.mosquitto.org` di default. Se quel server pubblico dovesse temporaneamente chiudere le connessioni anonime (`Unspecified error` / codice 128 senza `CONNACK`), è possibile sovrascrivere il broker al volo senza modificare `.env`:
> ```bash
> MQTT_BROKER=broker.hivemq.com .venv/bin/python service-b/app.py
> MQTT_BROKER=broker.hivemq.com .venv/bin/python service-a/app.py
> MQTT_BROKER=broker.hivemq.com .venv/bin/python simulator/simulator.py
> ```
> oppure utilizzare lo stack Docker Compose con Mosquitto locale (`docker compose up --build -d`).

> In alternativa con `pip`:
> ```bash
> python3 -m venv .venv
> .venv/bin/pip install -r simulator/requirements.txt -r service-a/requirements.txt -r service-b/requirements.txt
> ```

---

## Avvio con Docker Compose (broker locale Mosquitto)

```bash
docker compose up --build -d
docker compose logs -f
```

Nel `docker-compose.yml` la variabile `MQTT_BROKER` è sovrascritta a `mosquitto` e il database SQLite è persistito nel volume Docker `uf18_data` (`/data/uf18_aiot.db`). Per fermare tutto:

```bash
docker compose down
```

---

## API REST & Verifica con `curl`

| Endpoint | Descrizione |
| --- | --- |
| `GET /` | Dashboard HTML auto-aggiornante (ogni 2s) |
| `GET /health` | Stato servizio, connessione MQTT, broker, topic e uptime |
| `GET /raw?limit=50` | Ultime misure RAW ricevute (1–500) |
| `GET /events?limit=30` | Ultimi eventi di anomalia rilevati (1–500) |
| `GET /stats` | Metriche run attivo (totale, perdita %, rate Hz, TP/FP/FN/TN, Precision, Recall, F1, latenza ms) |

```bash
curl -s http://127.0.0.1:8000/health | jq .
curl -s http://127.0.0.1:8000/stats | jq .
curl -s "http://127.0.0.1:8000/events?limit=5" | jq .
curl -s "http://127.0.0.1:8000/raw?limit=5" | jq .
```

---

## Metriche di Valutazione

- **Perdita messaggi %**: `(expected_raw - total_raw) / expected_raw × 100`, con `expected_raw = max_seq - min_seq + 1` (target: **< 1%**).
- **Throughput Hz**: `(total_raw - 1) / (last_ts - first_ts)` (target: **>= 5 msg/s**, configurato a **6 Hz**).
- **Precision**: `TP / (TP + FP)` — affidabilità degli alert generati.
- **Recall**: `TP / (TP + FN)` — capacità di non perdere anomalie reali (spike e shift).
- **F1-Score**: media armonica tra Precision e Recall.
- **Latenza media di rilevamento**: media di `detected_ts_utc - ts_utc` in millisecondi.
