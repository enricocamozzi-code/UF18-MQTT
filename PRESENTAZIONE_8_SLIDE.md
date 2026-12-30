# PRESENTAZIONE UF18 — Pipeline MQTT AIoT (8 Slide)

Scaletta completa per la discussione orale del progetto UF18 (obiettivo 30 e lode + 2 bonus). Ogni slide include **messaggio chiave**, **punti da mostrare**, **supporto visivo** e **note speaker**.

---

## Slide 1 — Titolo, Contesto & Obiettivi
- **Messaggio chiave**: Monitoraggio predittivo industriale in tempo reale con architettura disaccoppiata MQTT e anomaly detection ibrida.
- **Punti slide**:
  - Titolo: *Pipeline End-to-End MQTT AIoT per Anomaly Detection su Telemetria Multi-Sensore*
  - Obiettivi progettuali: throughput >= 5 msg/s (target 6 Hz), perdita < 1%, rilevamento affidabile di `spike` e `shift`, persistenza e dashboard live.
  - Requisiti soddisfatti: 3 microservizi indipendenti, regola statistica + `IsolationForest`, API REST + SQLite + Docker Compose.
- **Visuale**: Logo/diagramma sintetico "Sense → Transport → Detect → Store & Visualize".
- **Note speaker**: Aprire chiarendo che il sistema risponde a un caso d'uso reale di predictive maintenance su motore industriale (`motor-line-01`) con temperatura e vibrazione RMS.

---

## Slide 2 — Architettura End-to-End & Contratti MQTT
- **Messaggio chiave**: Il broker MQTT disaccoppia completamente produzione, inferenza ML e persistenza.
- **Punti slide**:
  - Flusso: `Simulatore → Broker MQTT → Servizio A (ML) → Broker MQTT → Servizio B (SQLite + FastAPI + Dashboard)`.
  - Topic univoci:
    - `enrico/uf18/sensors/raw` (QoS 1, `retain=False`, ~6 Hz)
    - `enrico/uf18/sensors/events` (QoS 1, `retain=False`, event-driven)
  - Portabilità immediata via `.env`: `test.mosquitto.org` in locale, override `MQTT_BROKER=mosquitto` in Docker Compose.
  - Identità univoca per ogni client (`client_id` con UUID) per evitare collisioni su broker pubblici.
- **Visuale**: Diagramma Mermaid dell'architettura con etichette topic/QoS e porte (`1883`, `8000`).
- **Note speaker**: Sottolineare i benefici del publish/subscribe rispetto a REST polling: basso overhead, scalabilità verso più subscriber, resilienza alle disconnessioni tramite `reconnect_delay_set` e re-subscribe in `on_connect`.

---

## Slide 3 — Simulatore IoT & Anomalie Controllate
- **Messaggio chiave**: Un generatore realistico e riproducibile abilita la validazione oggettiva del modello con `ground_truth`.
- **Punti slide**:
  - 2 sensori: `temperature_c` (°C, baseline 45 °C) e `vibration_rms` (g, baseline 0.15 g) con ciclo operativo periodico di 30 campioni + rumore gaussiano.
  - Pacing deterministico con `time.monotonic()` a `SIM_RATE_HZ=6`.
  - Fase di baseline pulita: primi `TRAIN_SAMPLES=60` campioni (2 cicli completi) con `ground_truth=false`.
  - Anomalie iniettate dopo il training:
    - **Spike** (`prob=2%`): picco istantaneo su temperatura (`±3.5..6.0 °C`) e vibrazione (`+0.10..0.20 g`).
    - **Shift** (`prob=1%`, durata 20 campioni): deriva prolungata (`+4.5 °C`, `+0.12 g`).
  - Riproducibilità tramite `RANDOM_SEED=13` e campi `run_id`, `seq`, `ts_utc`, `ground_truth`, `anomaly_type`.
- **Visuale**: Estratto JSON di un messaggio normale e di uno spike/shift + grafico temporale dei 2 sensori.
- **Note speaker**: Evidenziare perché il ciclo operativo ha periodo 30: così i 60 campioni di training coprono due cicli completi, evitando falsi positivi sistematici dovuti a drift non visto in fase di fit.

---

## Slide 4 — Servizio A: Anomaly Detection Ibrida (Z-Score + IsolationForest)
- **Messaggio chiave**: L'unione in OR logico di statistica e ML massimizza la Recall mantenendo alta spiegabilità.
- **Punti slide**:
  - **Regola obbligatoria a finestra mobile**: `WINDOW_SIZE=30`, calcolo `z_temp` e `z_vib`, soglia `THRESHOLD_K=3.0`.
  - **Modello ML**: `StandardScaler` + `IsolationForest(n_estimators=100, contamination=0.03)` su 4 feature: `temperature_c`, `vibration_rms`, `t_delta`, `v_delta`.
  - **Decision rule**: `is_anomaly = threshold_flag OR ml_flag` (`detector`: `"zscore"`, `"isolation_forest"`, `"both"`).
  - **Design anti-avvelenamento**: la finestra mobile e `last_normal_*` si aggiornano **solo sui campioni normali** (impedisce l'assorbimento degli shift e i falsi positivi di coda dopo uno spike).
  - **Disaccoppiamento thread**: coda FIFO + worker dedicato per non bloccare il network loop MQTT durante il fit del modello.
- **Visuale**: Schema del pipeline di inferenza (feature → scaler → IF + finestra mobile → OR gate → publish event).
- **Note speaker**: Spiegare il valore aggiunto di `t_delta`/`v_delta` calcolati rispetto all'ultimo campione sano: catturano salti rapidi senza generare alert spuri quando il sensore rientra dal picco alla normalità.

---

## Slide 5 — Servizio B: SQLite Idempotente, FastAPI & Dashboard Live
- **Messaggio chiave**: Persistenza affidabile, API REST chiare e osservabilità immediata senza dipendenze frontend pesanti.
- **Punti slide**:
  - Sottoscrive simultaneamente `TOPIC_RAW` e `TOPIC_EVENTS`.
  - SQLite in modalità **WAL** (`journal_mode=WAL`, `busy_timeout=5000`) con `UNIQUE(run_id, seq)` e `INSERT OR IGNORE` per idempotenza QoS 1.
  - Tabelle normalizzate: `raw_measurements` e `anomaly_events`, con `LEFT JOIN` SQL per il calcolo della confusion matrix.
  - Endpoint FastAPI: `GET /health`, `GET /raw?limit=50`, `GET /events?limit=30`, `GET /stats`, `GET /` (dashboard).
  - Micro-dashboard Vanilla HTML/CSS/JS con refresh ogni 2s, card KPI, breakdown detector, matrice di confusione e grafici sparkline SVG inline.
- **Visuale**: Screenshot della dashboard su `http://127.0.0.1:8000` e risposta JSON di `/health`.
- **Note speaker**: Sottolineare il writer thread dedicato su coda per evitare lock su SQLite quando le API REST vengono interrogate ogni 2 secondi durante lo stream.

---

## Slide 6 — Metriche & Risultati Sperimentali
- **Messaggio chiave**: Doppia verifica end-to-end reale superata al primo tentativo su broker pubblico e su Docker Compose con perdita 0.0% e Recall 100%.
- **Punti slide**:
  - | Metrica | Docker Compose (`mosquitto`) | Broker pubblico (`broker.hivemq.com`) | Target |
    | --- | ---: | ---: | --- |
    | Messaggi RAW (`run_id` attivo) | 172 (`seq 1–172`) | 167 (`seq 1–167`) | — |
    | Throughput | **6.00 Hz** | **6.00 Hz** | `>= 5 Hz` |
    | Perdita messaggi | **0.00%** (0 persi) | **0.00%** (0 persi) | `< 1%` |
    | Anomalie rilevate | 25 (`both: 24`, `zscore: 1`, `IF: 0`) | 25 (`both: 24`, `zscore: 1`, `IF: 0`) | `> 0` |
    | Confusion Matrix | `TP=22 · FP=3 · FN=0 · TN=147` | `TP=22 · FP=3 · FN=0 · TN=142` | `FN ≈ 0` |
    | Precision / Recall / F1 | **88.0% / 100.0% / 93.6%** | **88.0% / 100.0% / 93.6%** | alto Recall |
    | Latenza media rilevamento | **32.65 ms** | **46.53 ms** | real-time |
  - Zero traceback, zero eccezioni, entrambi gli spike (`seq=93, 130`) e l'intero shift (`seq=100–119`) rilevati al 100%.
  - *(Nota: durante la verifica `test.mosquitto.org:1883` chiudeva immediatamente i pacchetti `CONNECT` dalla VM senza `CONNACK`, codice 128; `.env` mantiene `test.mosquitto.org` come default e la suite è stata validata sia su `broker.hivemq.com` sia su Mosquitto locale.)*
- **Visuale**: Tabella KPI reali + estratto output JSON di `GET /stats` e `GET /events?limit=5`.
- **Note speaker**: Sottolineare l'identità dei risultati statistici fra i due broker grazie a `RANDOM_SEED=13` e la differenza di soli ~14 ms sulla latenza media tra rete locale Docker (`32.65 ms`) e broker pubblico su Internet (`46.53 ms`). I 3 FP (`seq=88, 137, 145`) sono normali code gaussiane oltre 3σ / `contamination=0.03`, compromesso atteso per garantire `FN=0`.

---

## Slide 7 — Resilienza, Multi-Run & Deployment Docker Compose
- **Messaggio chiave**: Codice pronto sia per esecuzione locale rapida sia per deployment containerizzato riproducibile.
- **Punti slide**:
  - **Resilienza di rete**: retry con backoff esponenziale all'avvio, `reconnect_delay_set(1..30s)`, re-subscribe automatico in `on_connect`, retry publish nel simulatore.
  - **Gestione multi-run**: ogni avvio del simulatore genera un nuovo `run_id`; il Servizio A effettua reset e ri-addestramento automatico, il Servizio B isola i KPI sul run attivo.
  - **Orchestrazione Docker**: `docker-compose.yml` con Eclipse Mosquitto 2, healthcheck su broker e Servizio B, volume persistente `uf18_data` e override `MQTT_BROKER=mosquitto`.
  - **Zero crash**: gestione `SIGINT`/`SIGTERM` pulita con drenaggio code.
- **Visuale**: Estratto YAML dei `depends_on` con `condition: service_healthy` e schema volumi.
- **Note speaker**: Evidenziare il valore degli healthcheck per evitare race condition all'avvio del container `simulator` rispetto a broker, Servizio B e Servizio A.

---

## Slide 8 — Demo Live, Limiti Attuali & Sviluppi Futuri
- **Messaggio chiave**: Demo ripetibile in 3 comandi e roadmap chiara verso produzione industriale.
- **Punti slide**:
  - **Flusso demo live**: avvio `service-b`, `service-a`, `simulator` → attesa 10s training (60 campioni) → osservazione spike/shift in tempo reale su dashboard e `curl /stats`.
  - **Limiti noti**: autenticazione/TLS non abilitati in modalità demo, soglie statiche e singolo device (`motor-line-01`), SQLite su nodo singolo.
  - **Sviluppi futuri (+bonus vision)**:
    - TLS/MQTTS (porta 8883) e ACL su Mosquitto.
    - Persistenza time-series (InfluxDB / TimescaleDB) e Grafana.
    - Multi-device con topic wildcard `enrico/uf18/sensors/+/raw` e modelli online/drift adaptation.
    - Notifiche proactive (Telegram/Webhook) su shift prolungati.
- **Visuale**: Checklist demo 30 secondi + roadmap evolutiva in 3 step (Sicurezza → Scala → MLOps).
- **Note speaker**: Chiudere offrendosi di riavviare la pipeline in live durante l'esame o ispezionare qualsiasi endpoint REST e file di log.
