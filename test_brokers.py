"""
Test all three brokers (Mosquitto · EMQX · RabbitMQ) with a
Sparkplug B-style message.

Usage:
    pip install paho-mqtt
    python test_brokers.py

Make sure brokers are running first:
    docker compose up mosquitto emqx rabbitmq -d

Author : Dinesh Doifode
"""

import json
import time
import threading
import paho.mqtt.client as mqtt

BROKERS = [
    {"name": "Mosquitto", "host": "localhost", "port": 1883,  "color": "\033[92m"},
    {"name": "EMQX",      "host": "localhost", "port": 1884,  "color": "\033[94m"},
    {"name": "RabbitMQ",  "host": "localhost", "port": 1885,  "color": "\033[93m"},
]
RESET  = "\033[0m"
TOPIC  = "spBv1.0/Factory-A/DDATA/PLC-Line1/TempSensor-01"
RESULTS = {}

def make_payload(broker_name: str) -> bytes:
    return json.dumps({
        "timestamp": int(time.time() * 1000),
        "seq": 1,
        "broker": broker_name,
        "metrics": [
            {"name": "Temperature", "datatype": 10, "value": round(70 + (hash(broker_name) % 10), 2)},
            {"name": "Humidity",    "datatype": 10, "value": round(50 + (hash(broker_name) % 15), 2)},
            {"name": "Status",      "datatype": 12, "value": "ONLINE"},
        ],
    }).encode()

def test_broker(broker: dict):
    c   = broker["color"]
    n   = broker["name"]
    pfx = f"{c}[{n}]{RESET}"

    received = threading.Event()
    result   = {"published": False, "received": False, "latency_ms": None}

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            client.subscribe(TOPIC, qos=1)
        else:
            print(f"{pfx} ❌ Connection failed rc={rc}")

    def on_subscribe(client, userdata, mid, granted_qos):
        payload = make_payload(n)
        t0 = time.time()
        client.publish(TOPIC, payload, qos=1)
        result["publish_time"] = t0
        result["published"] = True
        print(f"{pfx} ✅ Published to {TOPIC}")

    def on_message(client, userdata, msg):
        latency = (time.time() - result.get("publish_time", time.time())) * 1000
        result["received"]   = True
        result["latency_ms"] = round(latency, 2)
        data = json.loads(msg.payload)
        print(f"{pfx} ✅ Received message")
        print(f"{pfx}    Topic   : {msg.topic}")
        print(f"{pfx}    Metrics : {len(data['metrics'])} metrics")
        for m in data["metrics"]:
            print(f"{pfx}      [{m['name']}] = {m['value']}")
        print(f"{pfx}    Latency : {result['latency_ms']}ms")
        received.set()

    client = mqtt.Client(client_id=f"test-{n}-{int(time.time())}")
    client.on_connect   = on_connect
    client.on_subscribe = on_subscribe
    client.on_message   = on_message

    try:
        client.connect(broker["host"], broker["port"], keepalive=10)
        client.loop_start()
        if not received.wait(timeout=8):
            print(f"{pfx} ⚠️  Timeout — broker may not be running on port {broker['port']}")
            result["error"] = "timeout"
    except ConnectionRefusedError:
        print(f"{pfx} ❌ Connection refused on {broker['host']}:{broker['port']}")
        print(f"{pfx}    Start broker with: docker compose up {n.lower()} -d")
        result["error"] = "refused"
    except Exception as e:
        print(f"{pfx} ❌ Error: {e}")
        result["error"] = str(e)
    finally:
        client.loop_stop()
        client.disconnect()

    RESULTS[n] = result

def main():
    print("\n" + "="*60)
    print("  Sparkplug B Broker Test — Mosquitto · EMQX · RabbitMQ")
    print("="*60 + "\n")

    threads = []
    for broker in BROKERS:
        t = threading.Thread(target=test_broker, args=(broker,))
        threads.append(t)

    # Run sequentially for cleaner output
    for t in threads:
        t.start()
        t.join()
        print()

    # Summary
    print("="*60)
    print("  SUMMARY")
    print("="*60)
    for broker in BROKERS:
        n = broker["name"]
        r = RESULTS.get(n, {})
        if r.get("received"):
            lat = r.get("latency_ms", "?")
            print(f"  {broker['color']}✅ {n:<12}{RESET}  pub+sub OK  latency={lat}ms")
        elif r.get("error") == "refused":
            print(f"  \033[91m❌ {n:<12}\033[0m  not running (docker compose up {n.lower()} -d)")
        else:
            print(f"  \033[91m❌ {n:<12}\033[0m  {r.get('error', 'unknown error')}")
    print()

if __name__ == "__main__":
    main()
