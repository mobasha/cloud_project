#!/usr/bin/env python3
"""
Temperature Observability Service
- Kafka consumer (confluent-kafka) with SSL, Avro OCF/raw deserialization (Apache avro)
- Aggregation per (experiment, measurement_id) across sensors
- Range detection + Notifications POST (with token query param)
- SQLite storage for carry-out phase history
- FastAPI REST: /temperature and /temperature/out-of-range
- Prometheus metrics: /metrics
- Listens on :3003
"""

import os, io, json, time, threading, logging, sqlite3, glob, signal
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass, field
import requests

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import PlainTextResponse
import uvicorn

from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

from confluent_kafka import Consumer, KafkaException
import avro.schema
from avro.io import DatumReader, BinaryDecoder
from avro.datafile import DataFileReader  # for Avro OCF

# ------------------------- Config -------------------------

def getenv(name: str, default: str) -> str:
    v = os.getenv(name)
    return v if v not in (None, "") else default

KAFKA_BOOTSTRAP = getenv("KAFKA_BOOTSTRAP",
                         "kafka1.dlandau.nl:19092,kafka2.dlandau.nl:29092,kafka3.dlandau.nl:39092")
KAFKA_TOPIC      = getenv("KAFKA_TOPIC", "experiment")  # <-- demo topic
KAFKA_GROUP_ID   = getenv("KAFKA_GROUP_ID", "obs-svc")
SSL_CA           = getenv("SSL_CA", "./auth/ca.crt")
SSL_KEYSTORE     = getenv("SSL_KEYSTORE", "./auth/kafka.keystore.pkcs12")
SSL_KEYSTORE_PWD = getenv("SSL_KEYSTORE_PASSWORD", "cc2023")

SCHEMA_DIR       = getenv("SCHEMA_DIR", "./schemas")
DB_PATH          = getenv("DB_PATH", "./data.db")

NOTIFY_BASE      = getenv("NOTIFY_BASE", "https://notifications-service-cec.ad.dlandau.nl/api/notify")
NOTIFY_TOKEN_FILE= getenv("NOTIFY_TOKEN_FILE", "./auth/token")
HTTP_PORT        = int(getenv("HTTP_PORT", "3003"))
REQUEST_TIMEOUT  = float(getenv("REQUEST_TIMEOUT", "10.0"))  # seconds for Notify POST
FINALIZE_GRACE_S = float(getenv("FINALIZE_GRACE_S", "2.5"))  # finalize partial aggregates after this

# Optional: if TLS verification to notifications host causes issues, set to "false"
NOTIFY_TLS_VERIFY = getenv("NOTIFY_TLS_VERIFY", "true").lower() == "true"

# ------------------------- Logging -------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
)
log = logging.getLogger("obs")

# ------------------------- Metrics -------------------------
KAFKA_MESSAGES   = Counter("kafka_messages_consumed_total", "Kafka messages consumed")
DESER_ERRORS     = Counter("deserialization_errors_total", "Avro deserialization errors")
EVENTS_HANDLED   = Counter("events_processed_total", "Events processed", ["record_name"])
NOTIFY_SENT      = Counter("notifications_sent_total", "Notifications sent", ["type"])
NOTIFY_ERRORS    = Counter("notifications_errors_total", "Notification errors", ["reason"])
NOTIFY_LATENCY   = Histogram("notifications_reported_latency_seconds",
                             "Latency value returned by notifications service (seconds)")
IN_RANGE_GAUGE   = Gauge("experiments_in_range", "Count of experiments currently in-range")
OUT_RANGE_GAUGE  = Gauge("experiments_out_of_range", "Count of experiments currently out-of-range")
PARTIAL_OPEN     = Gauge("open_partial_aggregations", "Number of open (partial) measurement aggregates")

# ------------------------- Storage (SQLite) -------------------------
def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("""
        CREATE TABLE IF NOT EXISTS experiments (
            experiment_id TEXT PRIMARY KEY,
            researcher    TEXT,
            lower_thr     REAL,
            upper_thr     REAL,
            sensors_json  TEXT,
            stabilized_notified INTEGER DEFAULT 0,
            started_at    REAL,
            terminated_at REAL
        );
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS measurements (
            experiment_id  TEXT,
            ts             REAL,
            temperature    REAL,
            measurement_id TEXT,
            complete       INTEGER,
            PRIMARY KEY (experiment_id, measurement_id)
        );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_meas_ts ON measurements(experiment_id, ts);")
    return conn

DB = db_connect()

# ------------------------- Schemas -------------------------
def load_schemas(schema_dir: str) -> Dict[str, avro.schema.Schema]:
    out = {}
    for path in glob.glob(os.path.join(schema_dir, "**", "*.avsc"), recursive=True):
        with open(path, "rb") as f:
            schema = avro.schema.parse(f.read())
        # index by both name and fullname for convenience
        if getattr(schema, "name", None):
            out[schema.name] = schema
        if getattr(schema, "fullname", None):
            out[schema.fullname] = schema
    if not out:
        log.warning("No .avsc files found under %s", schema_dir)
    else:
        log.info("Loaded %d Avro schemas", len(out))
    return out

SCHEMAS = load_schemas(SCHEMA_DIR)

def deserialize_any(payload: bytes, writer_schema=None) -> List[dict]:
    """Return list of records; supports OCF or raw datum."""
    if not payload:
        return []
    if payload[:4] == b"Obj\x01":  # Avro OCF
        bio = io.BytesIO(payload)
        reader = DataFileReader(bio, DatumReader())
        out = list(reader)
        reader.close()
        return out
    else:
        if writer_schema is None:
            raise ValueError("Raw Avro datum provided but no writer_schema available")
        bio = io.BytesIO(payload)
        dec = BinaryDecoder(bio)
        return [DatumReader(writer_schema).read(dec)]

# ------------------------- Domain State -------------------------
@dataclass
class ExperimentCfg:
    experiment_id: str
    researcher: str
    lower: float
    upper: float
    sensors: List[str]
    stabilized_notified: bool = False
    started_at: Optional[float] = None
    terminated_at: Optional[float] = None

@dataclass
class PartialAggregate:
    first_seen: float
    timestamp: float
    measurement_id: str
    cipher_data: str  # measurement_hash
    readings: Dict[str, float] = field(default_factory=dict)  # sensor_id -> temp

# in-memory state
EXPERIMENTS: Dict[str, ExperimentCfg] = {}
PARTIALS: Dict[Tuple[str, str], PartialAggregate] = {}  # (experiment, measurement_id) -> agg
RANGE_STATE: Dict[str, str] = {}  # experiment_id -> "IN" | "OUT" | "UNK"

def _update_range_gauges():
    in_cnt = sum(1 for s in RANGE_STATE.values() if s == "IN")
    out_cnt = sum(1 for s in RANGE_STATE.values() if s == "OUT")
    IN_RANGE_GAUGE.set(in_cnt)
    OUT_RANGE_GAUGE.set(out_cnt)

# ------------------------- Notifications -------------------------
def read_token(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except Exception as e:
        log.error("Failed to read token file %s: %s", path, e)
        return ""

NOTIFY_TOKEN = read_token(NOTIFY_TOKEN_FILE)

def notify(notification_type: str, researcher: str, experiment_id: str,
           measurement_id: str, cipher_data: str) -> None:
    """POST to notifications service; record metrics. Raises on failure."""
    url = f"{NOTIFY_BASE}?token={NOTIFY_TOKEN}"
    body = {
        "notification_type": notification_type,
        "researcher": researcher,
        "experiment_id": experiment_id,
        "measurement_id": measurement_id,
        "cipher_data": cipher_data,
    }
    try:
        resp = requests.post(url, json=body, timeout=REQUEST_TIMEOUT, verify=NOTIFY_TLS_VERIFY)
        resp.raise_for_status()
        # Response is a number: latency in seconds
        latency = float(resp.text.strip())
        NOTIFY_LATENCY.observe(latency)
        NOTIFY_SENT.labels(notification_type).inc()
        log.info("Notified %s for exp=%s meas=%s (latency %.3fs)",
                 notification_type, experiment_id, measurement_id, latency)
    except Exception as e:
        NOTIFY_ERRORS.labels(type(e).__name__).inc()
        log.error("Notification error (%s): %s", notification_type, e)
        raise

# ------------------------- Range / Aggregation -------------------------
def within(cfg: ExperimentCfg, temp: float) -> bool:
    return cfg.lower <= temp <= cfg.upper

def finalize_measurement(exp_id: str, agg: PartialAggregate, complete: bool):
    """Compute average, handle notifications, persist if in carry-out phase."""
    cfg = EXPERIMENTS.get(exp_id)
    if not cfg:
        return
    temps = list(agg.readings.values())
    if not temps:
        return
    avg = sum(temps) / len(temps)
    now_state = "IN" if within(cfg, avg) else "OUT"
    prev_state = RANGE_STATE.get(exp_id, "UNK")
    RANGE_STATE[exp_id] = now_state
    _update_range_gauges()

    # Phase behaviors:
    # (1) Stabilization: send "Stabilized" once when first enters range after stabilization start
    # We trigger this whenever started_at is None (not yet started) AND prev != "IN" AND now == "IN"
    if cfg.started_at is None and not cfg.stabilized_notified and now_state == "IN":
        try:
            notify("Stabilized", cfg.researcher, exp_id, agg.measurement_id, agg.cipher_data)
            cfg.stabilized_notified = True
            DB.execute("UPDATE experiments SET stabilized_notified=1 WHERE experiment_id=?", (exp_id,))
            DB.commit()
        except Exception:
            pass  # already counted as error in metrics

    # (2) Carry-out phase: store and possibly send OutOfRange on first OUT transition
    if cfg.started_at is not None:
        # store
        try:
            DB.execute(
                "INSERT OR REPLACE INTO measurements(experiment_id, ts, temperature, measurement_id, complete)"
                " VALUES (?, ?, ?, ?, ?)",
                (exp_id, agg.timestamp, avg, agg.measurement_id, 1 if complete else 0),
            )
            DB.commit()
        except Exception as e:
            log.error("DB insert error: %s", e)

        # notify on IN -> OUT edge
        if prev_state == "IN" and now_state == "OUT":
            try:
                notify("OutOfRange", cfg.researcher, exp_id, agg.measurement_id, agg.cipher_data)
            except Exception:
                pass

def add_sensor_measurement(rec: dict):
    """
    Handle sensor_temperature_measured record.
    Expected fields: experiment, sensor, measurement_id, timestamp, temperature, measurement_hash
    """
    exp_id = rec["experiment"]
    if exp_id not in EXPERIMENTS:
        # Ignore if no config yet
        return
    key = (exp_id, rec["measurement_id"])
    agg = PARTIALS.get(key)
    now = time.time()
    if not agg:
        agg = PartialAggregate(
            first_seen=now,
            timestamp=float(rec["timestamp"]),
            measurement_id=rec["measurement_id"],
            cipher_data=rec.get("measurement_hash", ""),
        )
        PARTIALS[key] = agg
    # record reading
    agg.readings[rec["sensor"]] = float(rec["temperature"])
    PARTIAL_OPEN.set(len(PARTIALS))

    # finalize if we have all sensors
    expected = len(EXPERIMENTS[exp_id].sensors)
    if len(agg.readings) >= expected:
        finalize_measurement(exp_id, agg, complete=True)
        PARTIALS.pop(key, None)
        PARTIAL_OPEN.set(len(PARTIALS))

def flush_partials_loop():
    """Finalize partial aggregates after a grace period."""
    while True:
        time.sleep(0.5)
        now = time.time()
        to_close = []
        for key, agg in list(PARTIALS.items()):
            if now - agg.first_seen >= FINALIZE_GRACE_S:
                to_close.append(key)
        for key in to_close:
            exp_id, _ = key
            agg = PARTIALS.pop(key, None)
            if agg:
                finalize_measurement(exp_id, agg, complete=False)
        PARTIAL_OPEN.set(len(PARTIALS))

# ------------------------- Kafka Consumer -------------------------
def parse_headers(kmsg) -> Dict[str, bytes]:
    headers = kmsg.headers() or []
    return {k: v for (k, v) in headers}

def with_schema_for(record_name: str):
    # Try exact, then last token after dot.
    return SCHEMAS.get(record_name) or SCHEMAS.get(record_name.split(".")[-1])

def handle_record(record_name: str, rec: dict):
    rn = record_name  # for metrics
    EVENTS_HANDLED.labels(rn).inc()

    # Normalize some record names across specs
    rn_lower = rn.lower()

    if rn_lower in ("experimentconfig", "experiment_config"):
        # fields: experiment, researcher, sensors[], temperature_range{upper_threshold, lower_threshold}
        exp_id = rec["experiment"]
        cfg = ExperimentCfg(
            experiment_id=exp_id,
            researcher=rec["researcher"],
            lower=float(rec["temperature_range"]["lower_threshold"]),
            upper=float(rec["temperature_range"]["upper_threshold"]),
            sensors=list(rec["sensors"]),
        )
        EXPERIMENTS[exp_id] = cfg
        DB.execute(
            "INSERT OR REPLACE INTO experiments(experiment_id, researcher, lower_thr, upper_thr, sensors_json, stabilized_notified)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (exp_id, cfg.researcher, cfg.lower, cfg.upper, json.dumps(cfg.sensors), 1 if cfg.stabilized_notified else 0),
        )
        DB.commit()
        RANGE_STATE.setdefault(exp_id, "UNK")
        _update_range_gauges()
        return

    if rn_lower in ("stabilization_started", "stabilizationstarted"):
        # nothing to persist; just mark range state unknown so we can detect first IN
        exp_id = rec["experiment"]
        RANGE_STATE[exp_id] = "OUT"  # start assuming OUT; will flip to IN when first in-range measurement arrives
        _update_range_gauges()
        return

    if rn_lower in ("experiment_started", "experimentstarted"):
        exp_id = rec["experiment"]
        cfg = EXPERIMENTS.get(exp_id)
        if cfg:
            cfg.started_at = float(rec.get("timestamp", time.time()))
            DB.execute("UPDATE experiments SET started_at=? WHERE experiment_id=?", (cfg.started_at, exp_id))
            DB.commit()
        return

    if rn_lower in ("experiment_terminated", "experimentterminated"):
        exp_id = rec["experiment"]
        cfg = EXPERIMENTS.get(exp_id)
        if cfg:
            cfg.terminated_at = float(rec.get("timestamp", time.time()))
            DB.execute("UPDATE experiments SET terminated_at=? WHERE experiment_id=?", (cfg.terminated_at, exp_id))
            DB.commit()
        return

    if rn_lower in ("sensor_temperature_measured", "sensortemperaturemeasured"):
        add_sensor_measurement(rec)
        return

def consumer_loop():
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "security.protocol": "SSL",
        "ssl.ca.location": SSL_CA,
        "ssl.keystore.location": SSL_KEYSTORE,
        "ssl.keystore.password": SSL_KEYSTORE_PWD,
        "ssl.endpoint.identification.algorithm": "none",
    }
    consumer = Consumer(conf)

    def _on_assign(_c, parts):
        log.info("Assigned: %s", parts)

    consumer.subscribe([KAFKA_TOPIC], on_assign=_on_assign)
    log.info("Kafka consumer started, topic=%s, group=%s", KAFKA_TOPIC, KAFKA_GROUP_ID)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error("Kafka error: %s", msg.error())
                continue

            KAFKA_MESSAGES.inc()
            headers = parse_headers(msg)
            rn_bytes = headers.get("record_name")
            if not rn_bytes:
                # skip messages without record_name
                continue
            try:
                record_name = rn_bytes.decode("utf-8")
            except Exception:
                record_name = str(rn_bytes)

            # schema for raw (ignored by OCF)
            schema = with_schema_for(record_name)

            try:
                records = deserialize_any(msg.value(), schema)
            except Exception as e:
                DESER_ERRORS.inc()
                log.error("Deserialization failed for %s: %s (first bytes: %s)",
                          record_name, e, (msg.value() or b"")[:16].hex())
                continue

            for rec in records:
                try:
                    handle_record(record_name, rec)
                except Exception as e:
                    log.error("Handler error for %s: %s", record_name, e)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        log.info("Kafka consumer stopped")

# ------------------------- REST API -------------------------
app = FastAPI(title="Temperature Observability Service", version="1.0")

@app.get("/health", response_class=PlainTextResponse)
def health():
    return "ok"

@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/temperature")
def get_temperature(
    experiment_id: str = Query(..., alias="experiment-id"),
    start_time: float = Query(..., alias="start-time"),
    end_time: float = Query(..., alias="end-time"),
):
    try:
        cur = DB.execute(
            "SELECT ts as timestamp, temperature FROM measurements "
            "WHERE experiment_id=? AND ts>=? AND ts<=? "
            "ORDER BY ts ASC",
            (experiment_id, start_time, end_time),
        )
        rows = cur.fetchall()
        return [{"timestamp": r["timestamp"], "temperature": r["temperature"]} for r in rows]
    except Exception as e:
        log.error("DB query error: %s", e)
        raise HTTPException(status_code=500, detail="database error")

@app.get("/temperature/out-of-range")
def out_of_range(experiment_id: str = Query(..., alias="experiment-id")):
    # Look up thresholds
    cur = DB.execute("SELECT lower_thr, upper_thr FROM experiments WHERE experiment_id=?", (experiment_id,))
    row = cur.fetchone()
    if not row:
        return []
    lo, hi = float(row["lower_thr"]), float(row["upper_thr"])
    cur = DB.execute(
        "SELECT ts as timestamp, temperature FROM measurements "
        "WHERE experiment_id=? AND (temperature<? OR temperature>?) "
        "ORDER BY ts ASC",
        (experiment_id, lo, hi),
    )
    rows = cur.fetchall()
    return [{"timestamp": r["timestamp"], "temperature": r["temperature"]} for r in rows]

# ------------------------- Boot -------------------------
def start_background_threads():
    t1 = threading.Thread(target=consumer_loop, name="kafka-consumer", daemon=True)
    t1.start()
    t2 = threading.Thread(target=flush_partials_loop, name="flush-partials", daemon=True)
    t2.start()

if __name__ == "__main__":
    # graceful shutdown for local runs
    signal.signal(signal.SIGTERM, lambda *_: exit(0))
    start_background_threads()
    log.info("HTTP server on :%d", HTTP_PORT)
    uvicorn.run(app, host="0.0.0.0", port=HTTP_PORT)
