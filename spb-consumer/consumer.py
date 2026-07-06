"""
Sparkplug B Consumer — Subscribes to all spBv1.0/# topics,
decodes protobuf payloads, tracks device state, and writes
metrics to TimescaleDB.

Author : Dinesh Doifode
GitHub : https://github.com/dinesh21doifode
"""

import os
import time
import logging
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional

import paho.mqtt.client as mqtt
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Config ───────────────────────────────────────────────────────────
MQTT_HOST     = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT     = int(os.getenv("MQTT_PORT", "1883"))
TIMESCALE_DSN = os.getenv(
    "TIMESCALE_DSN",
    "postgresql://iotuser:iotpass@localhost:5432/iotdb"
)
SUBSCRIBE_TOPIC = "spBv1.0/#"
CLIENT_ID       = "spb-consumer-001"

# ── Try protobuf import ───────────────────────────────────────────────
try:
    import sparkplug_b_pb2 as spb
    USE_PROTOBUF = True
    log.info("Protobuf decoding enabled")
except ImportError:
    USE_PROTOBUF = False
    log.warning("sparkplug_b_pb2 not found — JSON fallback mode")

# Sparkplug B datatype map
DATATYPE_MAP = {
    1: "INT8", 2: "INT16", 3: "INT32", 4: "INT64",
    5: "UINT8", 6: "UINT16", 7: "UINT32", 8: "UINT64",
    9: "FLOAT", 10: "FLOAT", 11: "DOUBLE",
    12: "BOOLEAN", 13: "STRING", 14: "DATETIME", 15: "TEXT",
}

# ── DB connection pool ────────────────────────────────────────────────
_conn: Optional[psycopg2.extensions.connection] = None

def get_conn():
    global _conn
    if _conn is None or _conn.closed:
        retries = 0
        while retries < 10:
            try:
                _conn = psycopg2.connect(TIMESCALE_DSN)
                _conn.autocommit = False
                log.info("Connected to TimescaleDB")
                break
            except Exception as e:
                retries += 1
                log.error(f"DB connect failed ({retries}/10): {e}. Retrying in 3s…")
                time.sleep(3)
    return _conn

# ── Topic parser ──────────────────────────────────────────────────────

@dataclass
class SpbTopic:
    namespace:    str
    group_id:     str
    message_type: str
    edge_node_id: str
    device_id:    Optional[str] = None

    @staticmethod
    def parse(topic: str) -> Optional["SpbTopic"]:
        parts = topic.split("/")
        if len(parts) < 4:
            return None
        return SpbTopic(
            namespace    = parts[0],
            group_id     = parts[1],
            message_type = parts[2],
            edge_node_id = parts[3],
            device_id    = parts[4] if len(parts) > 4 else None,
        )

# ── Payload decoder ───────────────────────────────────────────────────

@dataclass
class DecodedMetric:
    name:        str
    value_float: Optional[float] = None
    value_bool:  Optional[bool]  = None
    value_int:   Optional[int]   = None
    value_str:   Optional[str]   = None
    datatype:    str = "UNKNOWN"
    timestamp:   datetime = field(default_factory=lambda: datetime.now(timezone.utc))

def decode_payload(raw: bytes) -> list[DecodedMetric]:
    if USE_PROTOBUF:
        return _decode_protobuf(raw)
    else:
        return _decode_json(raw)

def _decode_protobuf(raw: bytes) -> list[DecodedMetric]:
    payload = spb.Payload()
    payload.ParseFromString(raw)
    results = []
    for m in payload.metrics:
        dm = DecodedMetric(
            name      = m.name,
            datatype  = DATATYPE_MAP.get(m.datatype, "UNKNOWN"),
            timestamp = datetime.fromtimestamp(m.timestamp / 1000, tz=timezone.utc),
        )
        if m.HasField("float_value"):
            dm.value_float = round(m.float_value, 6)
        elif m.HasField("double_value"):
            dm.value_float = m.double_value
        elif m.HasField("int_value"):
            dm.value_int = m.int_value
        elif m.HasField("long_value"):
            dm.value_int = m.long_value
        elif m.HasField("boolean_value"):
            dm.value_bool = m.boolean_value
        elif m.HasField("string_value"):
            dm.value_str = m.string_value
        results.append(dm)
    return results

def _decode_json(raw: bytes) -> list[DecodedMetric]:
    import json
    data = json.loads(raw)
    ts = datetime.fromtimestamp(data.get("timestamp", time.time()*1000) / 1000, tz=timezone.utc)
    results = []
    for m in data.get("metrics", []):
        dt = m.get("datatype", 10)
        dm = DecodedMetric(name=m["name"], datatype=DATATYPE_MAP.get(dt, "UNKNOWN"), timestamp=ts)
        val = m.get("value")
        if isinstance(val, bool):
            dm.value_bool = val
        elif isinstance(val, int):
            dm.value_int = val
        elif isinstance(val, float):
            dm.value_float = val
        elif isinstance(val, str):
            dm.value_str = val
        results.append(dm)
    return results

# ── DB writers ────────────────────────────────────────────────────────

def write_metrics(t: SpbTopic, metrics: list[DecodedMetric]):
    if not metrics:
        return
    conn = get_conn()
    rows = [
        (
            m.timestamp,
            t.group_id,
            t.edge_node_id,
            t.device_id or "",
            m.name,
            m.value_float,
            m.value_bool,
            m.value_int,
            m.value_str,
            m.datatype,
        )
        for m in metrics
    ]
    sql = """
        INSERT INTO device_metrics
            (time, group_id, edge_node, device_id, metric_name,
             value_float, value_bool, value_int, value_str, datatype)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    try:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows)
        conn.commit()
        log.debug(f"Wrote {len(rows)} metrics to TimescaleDB")
    except Exception as e:
        conn.rollback()
        log.error(f"DB write failed: {e}")

def upsert_device_state(t: SpbTopic, state: str):
    conn = get_conn()
    sql = """
        INSERT INTO device_state (group_id, edge_node, device_id, state, last_seen)
        VALUES (%s, %s, %s, %s, NOW())
        ON CONFLICT (group_id, edge_node, COALESCE(device_id, ''))
        DO UPDATE SET state = EXCLUDED.state, last_seen = NOW()
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (t.group_id, t.edge_node_id, t.device_id, state))
        conn.commit()
        log.info(f"Device state → {t.group_id}/{t.edge_node_id}/{t.device_id} = {state}")
    except Exception as e:
        conn.rollback()
        log.error(f"Device state update failed: {e}")

# ── MQTT message handler ──────────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info(f"Connected to broker {MQTT_HOST}:{MQTT_PORT}")
        client.subscribe(SUBSCRIBE_TOPIC, qos=1)
        log.info(f"Subscribed to {SUBSCRIBE_TOPIC}")
    else:
        log.error(f"Connection failed: rc={rc}")

def on_message(client, userdata, msg):
    t = SpbTopic.parse(msg.topic)
    if not t:
        log.warning(f"Ignoring non-Sparkplug topic: {msg.topic}")
        return

    mt = t.message_type
    log.info(f"[{mt}] {msg.topic}  ({len(msg.payload)} bytes)")

    # ── DEATH messages ── broker publishes these on disconnect
    if mt in ("NDEATH", "DDEATH"):
        upsert_device_state(t, "OFFLINE")
        return

    # ── BIRTH messages ── full state snapshot
    if mt in ("NBIRTH", "DBIRTH"):
        upsert_device_state(t, "ONLINE")

    # ── Decode and store all metric-bearing messages
    if mt in ("NBIRTH", "DBIRTH", "NDATA", "DDATA"):
        try:
            metrics = decode_payload(msg.payload)
            if metrics:
                write_metrics(t, metrics)
                for m in metrics:
                    val = m.value_float or m.value_int or m.value_bool or m.value_str
                    log.info(f"  [{m.name}] = {val}  ({m.datatype})")
        except Exception as e:
            log.error(f"Payload decode error: {e}")

def on_disconnect(client, userdata, rc):
    log.warning(f"Disconnected from broker (rc={rc})")

# ── Main ──────────────────────────────────────────────────────────────

def main():
    log.info("Sparkplug B Consumer starting…")
    log.info(f"  Broker  : {MQTT_HOST}:{MQTT_PORT}")
    log.info(f"  Topic   : {SUBSCRIBE_TOPIC}")

    # Ensure DB is reachable before subscribing
    get_conn()

    client = mqtt.Client(client_id=CLIENT_ID, clean_session=True)
    client.on_connect    = on_connect
    client.on_message    = on_message
    client.on_disconnect = on_disconnect

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as e:
            log.error(f"Cannot connect to broker: {e}. Retrying in 5s…")
            time.sleep(5)

    log.info("Consumer running. Ctrl+C to stop.")
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        log.info("Shutting down consumer…")
    finally:
        client.disconnect()

if __name__ == "__main__":
    main()
