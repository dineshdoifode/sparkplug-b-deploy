"""
Sparkplug B Publisher — Simulates an ESP32 / PLC edge device.

Lifecycle:
  1. Connect → register LWT (NDEATH)
  2. Publish NBIRTH  (edge node birth certificate)
  3. Publish DBIRTH  (device birth certificate, all metrics)
  4. Publish DDATA   (delta — only changed metrics, every N seconds)
  5. On disconnect   → broker auto-publishes NDEATH via LWT

Author : Dinesh Doifode
GitHub : https://github.com/dinesh21doifode
"""

import os
import time
import random
import logging
import struct

import paho.mqtt.client as mqtt

# ── Config from environment ──────────────────────────────────────────
MQTT_HOST        = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT        = int(os.getenv("MQTT_PORT", "1883"))
GROUP_ID         = os.getenv("GROUP_ID", "Factory-A")
EDGE_NODE_ID     = os.getenv("EDGE_NODE_ID", "PLC-Line1")
DEVICE_ID        = os.getenv("DEVICE_ID", "TempSensor-01")
PUBLISH_INTERVAL = int(os.getenv("PUBLISH_INTERVAL", "5"))
CLIENT_ID        = f"spb-publisher-{EDGE_NODE_ID}-{DEVICE_ID}"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

NS = "spBv1.0"

# ── Try importing compiled protobuf; fall back to JSON stub ──────────
try:
    import sparkplug_b_pb2 as spb
    USE_PROTOBUF = True
    log.info("Using Sparkplug B protobuf encoding")
except ImportError:
    USE_PROTOBUF = False
    log.warning("sparkplug_b_pb2 not found — using JSON stub payload (run protoc first)")

# ── Sequence counter ─────────────────────────────────────────────────
_seq = 0

def next_seq() -> int:
    global _seq
    v = _seq
    _seq = (_seq + 1) % 256
    return v

def now_ms() -> int:
    return int(time.time() * 1000)

# ── Payload builders ─────────────────────────────────────────────────

def _encode(metrics: list[dict]) -> bytes:
    """Encode metrics list to protobuf or JSON stub."""
    if USE_PROTOBUF:
        payload = spb.Payload()
        payload.timestamp = now_ms()
        payload.seq = next_seq()
        for m in metrics:
            metric = payload.metrics.add()
            metric.name      = m["name"]
            metric.timestamp = now_ms()
            metric.datatype  = m["datatype"]
            if m["datatype"] == 10:   # FLOAT
                metric.float_value   = float(m["value"])
            elif m["datatype"] == 11: # DOUBLE
                metric.double_value  = float(m["value"])
            elif m["datatype"] == 5:  # INT32
                metric.int_value     = int(m["value"])
            elif m["datatype"] == 8:  # BOOLEAN
                metric.boolean_value = bool(m["value"])
            elif m["datatype"] == 12: # STRING
                metric.string_value  = str(m["value"])
        return payload.SerializeToString()
    else:
        import json
        return json.dumps({
            "timestamp": now_ms(),
            "seq": next_seq(),
            "metrics": metrics,
        }).encode()

# Sparkplug B datatype constants
FLOAT   = 10
DOUBLE  = 11
INT32   = 5
BOOLEAN = 8
STRING  = 12

def make_nbirth() -> bytes:
    """NBIRTH — edge node birth certificate (full state)."""
    return _encode([
        {"name": "bdSeq",   "datatype": INT32,   "value": 0},
        {"name": "Node/FW", "datatype": STRING,  "value": "v1.2.0"},
        {"name": "Node/OS", "datatype": STRING,  "value": "FreeRTOS"},
    ])

def make_dbirth(temperature: float, humidity: float, pressure: float) -> bytes:
    """DBIRTH — device birth certificate (all metrics, current values)."""
    return _encode([
        {"name": "Temperature", "datatype": FLOAT,   "value": temperature},
        {"name": "Humidity",    "datatype": FLOAT,   "value": humidity},
        {"name": "Pressure",    "datatype": FLOAT,   "value": pressure},
        {"name": "Status",      "datatype": BOOLEAN, "value": True},
        {"name": "RPM",         "datatype": INT32,   "value": 1450},
        {"name": "DeviceModel", "datatype": STRING,  "value": "ESP32-WROOM-32"},
    ])

def make_ddata(changed_metrics: list[dict]) -> bytes:
    """DDATA — delta publish (only changed metrics)."""
    return _encode(changed_metrics)

def make_ndeath() -> bytes:
    """NDEATH — used as LWT payload."""
    return _encode([{"name": "bdSeq", "datatype": INT32, "value": 0}])

# ── Topic helpers ────────────────────────────────────────────────────

def topic(msg_type: str, device: str | None = None) -> str:
    base = f"{NS}/{GROUP_ID}/{msg_type}/{EDGE_NODE_ID}"
    return f"{base}/{device}" if device else base

# ── MQTT callbacks ───────────────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info(f"Connected to broker {MQTT_HOST}:{MQTT_PORT}")
        _publish_birth(client)
    else:
        log.error(f"Connection failed: rc={rc}")

def on_disconnect(client, userdata, rc):
    log.warning(f"Disconnected (rc={rc}). Broker will publish NDEATH via LWT.")

def on_publish(client, userdata, mid):
    log.debug(f"Message published (mid={mid})")

# ── Birth sequence ───────────────────────────────────────────────────

def _publish_birth(client):
    # 1. NBIRTH — register edge node
    client.publish(topic("NBIRTH"), make_nbirth(), qos=1, retain=False)
    log.info(f"NBIRTH → {topic('NBIRTH')}")
    time.sleep(0.1)

    # 2. DBIRTH — register device + all current metric values
    t  = round(random.uniform(68, 78), 2)
    h  = round(random.uniform(40, 60), 2)
    p  = round(random.uniform(1010, 1015), 2)
    client.publish(topic("DBIRTH", DEVICE_ID), make_dbirth(t, h, p), qos=1, retain=False)
    log.info(f"DBIRTH → {topic('DBIRTH', DEVICE_ID)}  T={t}°C  H={h}%  P={p}hPa")

# ── Main loop ────────────────────────────────────────────────────────

def main():
    log.info(f"Sparkplug B Publisher starting…")
    log.info(f"  Group   : {GROUP_ID}")
    log.info(f"  Node    : {EDGE_NODE_ID}")
    log.info(f"  Device  : {DEVICE_ID}")
    log.info(f"  Broker  : {MQTT_HOST}:{MQTT_PORT}")

    client = mqtt.Client(client_id=CLIENT_ID, clean_session=True)
    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish    = on_publish

    # Register LWT — broker auto-publishes this on unexpected disconnect
    client.will_set(
        topic("NDEATH"),
        payload=make_ndeath(),
        qos=1,
        retain=False,
    )
    log.info(f"LWT registered → {topic('NDEATH')}")

    # Connect with retry
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as e:
            log.error(f"Cannot connect: {e}. Retrying in 5s…")
            time.sleep(5)

    client.loop_start()

    # Track previous values for delta publishing
    prev = {"Temperature": None, "Humidity": None, "RPM": None}

    try:
        while True:
            time.sleep(PUBLISH_INTERVAL)

            # Simulate sensor readings
            temp  = round(random.uniform(65, 85), 2)
            humid = round(random.uniform(35, 65), 2)
            rpm   = random.randint(1400, 1500)

            # Only publish metrics that changed (delta)
            changed = []
            if prev["Temperature"] != temp:
                changed.append({"name": "Temperature", "datatype": FLOAT, "value": temp})
                prev["Temperature"] = temp
            if prev["Humidity"] != humid:
                changed.append({"name": "Humidity", "datatype": FLOAT, "value": humid})
                prev["Humidity"] = humid
            if prev["RPM"] != rpm:
                changed.append({"name": "RPM", "datatype": INT32, "value": rpm})
                prev["RPM"] = rpm

            if changed:
                payload = make_ddata(changed)
                client.publish(topic("DDATA", DEVICE_ID), payload, qos=0)
                names = [m["name"] for m in changed]
                log.info(f"DDATA → {topic('DDATA', DEVICE_ID)}  changed={names}")
            else:
                log.debug("No metric changes — skipping DDATA")

    except KeyboardInterrupt:
        log.info("Shutting down publisher…")
    finally:
        # Graceful NDEATH
        client.publish(topic("NDEATH"), make_ndeath(), qos=1)
        log.info(f"NDEATH published → {topic('NDEATH')}")
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    main()
