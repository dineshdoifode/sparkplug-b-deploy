# Sparkplug B Explained 🔌

> **A complete, runnable reference implementation of Sparkplug B over MQTT**  
> For the full technical breakdown, read my LinkedIn post →  
> *[Sparkplug B Explained for Software Engineers](#)*

![Architecture Overview](docs/images/architecture-overview.png)

---

## What Is This Repo?

This repo accompanies my LinkedIn post on **Sparkplug B** — the open specification that adds a topic namespace, protobuf payload encoding, and device session state management on top of MQTT.

Everything in the post is runnable here:

| What | Where |
|---|---|
| All 3 MQTT brokers (Mosquitto, EMQX, RabbitMQ) | `docker-compose.yml` |
| Sparkplug B publisher (simulates ESP32 / PLC) | `spb-publisher/` |
| Sparkplug B consumer (decodes → TimescaleDB) | `spb-consumer/` |
| TimescaleDB schema with hypertable | `docker/init-db.sql` |
| Grafana auto-provisioned datasource | `docker/grafana/` |
| Quick broker test script | `test_brokers.py` |

---

## Architecture

### Full System

![Full System Architecture](docs/images/full-system-architecture.png)

```
┌────────────────────────────────────────────────────────────┐
│  FIELD LAYER                                               │
│  ESP32 / PLC / RTU / Modbus Gateway                       │
│       │  Sparkplug B over MQTT TLS                        │
└───────┼────────────────────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────────────────────────┐
│  EMQX BROKER  (Sparkplug B aware)                        │
│  • Validates topic namespace                              │
│  • Holds NDEATH LWT per node                             │
│  • Rule Engine: routes DDATA → Kafka / TimescaleDB       │
│  • Dashboard: live device session state                  │
└────────────┬──────────────────────────────────────────────┘
             │
   ┌─────────┴─────────┐
   ▼                   ▼
Kafka Topics    Primary App (SCADA/MES)
spb.ddata       • Subscribes spBv1.0/#
spb.birth       • Maintains device registry
spb.death       • Sends NCMD / DCMD
   │
   ▼
Python / Go Consumer Services
• Decode protobuf
• Write → TimescaleDB
• Trigger alarms → PagerDuty
   │
   ▼
TimescaleDB → Grafana
```

### Session State Machine

![Session State Machine](docs/images/session-state-machine.png)

```
[Edge Node Boots]
      │
      ▼
Register LWT → NDEATH (broker holds this)
      │
      ▼
Publish NBIRTH  (full metric snapshot)
      │
      ▼
Publish DBIRTH for each device
      │
      ▼
Publish DDATA   (delta — only changed metrics)  ← runs every N seconds
      │
[Node Disconnects]
      │
      ▼
Broker auto-publishes NDEATH
Backend marks node OFFLINE
      │
[Node Reconnects → cycle repeats from NBIRTH]
```

---

## Sparkplug B Topic Namespace

```
spBv1.0 / {group_id} / {message_type} / {edge_node_id} / {device_id}
```

| Component | Example |
|---|---|
| `spBv1.0` | Always this namespace |
| `group_id` | `Factory-A` |
| `message_type` | `DDATA` |
| `edge_node_id` | `PLC-Line1` |
| `device_id` | `TempSensor-01` |

**Full example:**
```
spBv1.0/Factory-A/DDATA/PLC-Line1/TempSensor-01
```

### Message Types

| Type | Direction | Description |
|---|---|---|
| `NBIRTH` | Node → Broker | Edge node online — full metric snapshot |
| `NDEATH` | Broker → All | Edge node offline — published via LWT |
| `NDATA` | Node → Broker | Edge node data (delta) |
| `NCMD` | App → Node | Command to edge node |
| `DBIRTH` | Node → Broker | Device online — full metric snapshot |
| `DDEATH` | Broker → All | Device offline |
| `DDATA` | Node → Broker | Device data (delta) ← most common |
| `DCMD` | App → Device | Command to device |

---

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) + [Docker Compose](https://docs.docker.com/compose/)
- Python 3.10+ (for running test scripts locally)

### 1. Clone

```bash
git clone https://github.com/dinesh21doifode/sparkplug-b-explained.git
cd sparkplug-b-explained
```

### 2. Copy environment file

```bash
cp .env.example .env
```

### 3. Start everything

```bash
docker compose up -d
```

That's it. All services start in the correct order.

### 4. Verify services are running

```bash
docker compose ps
```

Expected output:
```
NAME             STATUS    PORTS
mosquitto        running   0.0.0.0:1883->1883/tcp
emqx             running   0.0.0.0:1884->1883/tcp, 0.0.0.0:18083->18083/tcp
rabbitmq         running   0.0.0.0:1885->1883/tcp, 0.0.0.0:15672->15672/tcp
timescaledb      running   0.0.0.0:5432->5432/tcp
grafana          running   0.0.0.0:3000->3000/tcp
spb-publisher    running
spb-consumer     running
```

---

## Access All UIs

| Service | URL | Username | Password |
|---|---|---|---|
| EMQX Dashboard | http://localhost:18083 | `admin` | `admin123` |
| RabbitMQ Management | http://localhost:15672 | `admin` | `admin123` |
| Grafana | http://localhost:3000 | `admin` | `admin123` |

---

## Broker Ports

| Broker | MQTT Port | Purpose |
|---|---|---|
| Mosquitto | `1883` | Edge / lightweight |
| EMQX | `1884` | Cloud / production |
| RabbitMQ | `1885` | Backend services |

---

## Run the Broker Test Script

Tests publish + subscribe on all three brokers in one shot:

```bash
# Install dependency
pip install paho-mqtt

# Make sure brokers are running
docker compose up mosquitto emqx rabbitmq -d

# Run test
python test_brokers.py
```

Expected output:
```
============================================================
  Sparkplug B Broker Test — Mosquitto · EMQX · RabbitMQ
============================================================

[Mosquitto] ✅ Published to spBv1.0/Factory-A/DDATA/PLC-Line1/TempSensor-01
[Mosquitto] ✅ Received message
[Mosquitto]    Metrics : 3 metrics
[Mosquitto]      [Temperature] = 72.4
[Mosquitto]      [Humidity]    = 55.1
[Mosquitto]      [Status]      = ONLINE
[Mosquitto]    Latency : 3.2ms

[EMQX]      ✅ Published ...
...

============================================================
  SUMMARY
============================================================
  ✅ Mosquitto     pub+sub OK  latency=3.2ms
  ✅ EMQX          pub+sub OK  latency=5.1ms
  ✅ RabbitMQ      pub+sub OK  latency=8.4ms
```

---

## Run Publisher / Consumer Locally (Without Docker)

```bash
# Install dependencies
pip install paho-mqtt protobuf grpcio-tools psycopg2-binary

# Compile protobuf schema
cd spb-publisher
python -m grpc_tools.protoc -I. --python_out=. sparkplug_b.proto

# Run publisher (simulates ESP32/PLC)
MQTT_HOST=localhost MQTT_PORT=1884 python publisher.py

# In another terminal — run consumer
cd ../spb-consumer
python -m grpc_tools.protoc -I. --python_out=. sparkplug_b.proto
MQTT_HOST=localhost MQTT_PORT=1884 python consumer.py
```

---

## Watch Live Metrics in Grafana

1. Open http://localhost:3000 (admin / admin123)
2. Navigate to **Dashboards → IoT**
3. You'll see Temperature, Humidity, RPM panels auto-updating every 5 seconds

To query TimescaleDB directly:

```sql
-- Last 10 metric readings
SELECT time, device_id, metric_name, value_float
FROM device_metrics
ORDER BY time DESC
LIMIT 10;

-- Per-minute average temperature
SELECT bucket, avg_value, min_value, max_value
FROM metrics_per_minute
WHERE metric_name = 'Temperature'
  AND device_id   = 'TempSensor-01'
ORDER BY bucket DESC
LIMIT 30;

-- Device online/offline status
SELECT * FROM device_state ORDER BY last_seen DESC;
```

---

## Project Structure

```
sparkplug-b-explained/
│
├── docker-compose.yml              # All services
├── .env.example                    # Environment template
├── test_brokers.py                 # Quick broker test
│
├── mosquitto/
│   └── config/mosquitto.conf       # Mosquitto config
│
├── rabbitmq/
│   └── rabbitmq.conf               # RabbitMQ + MQTT plugin config
│
├── spb-publisher/                  # Simulates ESP32 / PLC device
│   ├── publisher.py                # NBIRTH → DBIRTH → DDATA loop
│   ├── sparkplug_b.proto           # Official Sparkplug B proto schema
│   ├── requirements.txt
│   └── Dockerfile
│
├── spb-consumer/                   # Subscribes spBv1.0/# → TimescaleDB
│   ├── consumer.py                 # Decode protobuf → write DB
│   ├── sparkplug_b.proto
│   ├── requirements.txt
│   └── Dockerfile
│
├── docker/
│   ├── init-db.sql                 # TimescaleDB schema + hypertable
│   └── grafana/
│       └── provisioning/
│           ├── datasources/        # Auto-connect TimescaleDB
│           └── dashboards/         # Auto-load IoT dashboard
│
└── docs/
    └── images/                     # Architecture diagrams
```

---

## Broker Comparison

| Feature | Mosquitto | EMQX | RabbitMQ |
|---|:---:|:---:|:---:|
| MQTT 5.0 | ✅ | ✅ | ⚠️ 3.1.1 only |
| Clustering | ❌ | ✅ | ✅ |
| Rule Engine | ❌ | ✅ | ❌ |
| Sparkplug B native | ❌ | ✅ | ❌ |
| Web Dashboard | ❌ | ✅ | ✅ |
| Memory footprint | ~5MB | ~200MB | ~80MB |
| Best for | Edge / constrained | Cloud IoT platform | Backend microservices |
| Max connections | ~10K | 100M+ (cluster) | ~100K |

---

## Key Concepts Summary

**Why Sparkplug B?**
- MQTT solves transport. Sparkplug B solves **structure**.
- Defines exact topic namespace, payload schema, and device lifecycle.

**Delta Publishing**
- After `DBIRTH`, `DDATA` only sends **changed metrics**.
- A device with 50 metrics publishes only the 3 that changed → massive bandwidth savings.

**Birth/Death Certificates**
- `NBIRTH` / `DBIRTH` → device came online, here's full state.
- `NDEATH` / `DDEATH` → broker auto-publishes via LWT on disconnect.
- Backend always knows exact device state without polling.

**Protobuf over JSON**
- 3–10x smaller payloads.
- Fully typed — no parsing ambiguity.
- Works on constrained embedded hardware.

---

## Related Posts

- [Mosquitto vs EMQX vs RabbitMQ — Which broker for production?](#)
- [EMQX Rule Engine: route MQTT → TimescaleDB without code](#)
- [How to bridge Mosquitto edge → EMQX cloud over TLS](#)

---

## Author

**Dinesh Doifode**  
Sr. IoT Platform & Backend Engineer  
6+ years building Industrial IoT, distributed systems, and real-time data pipelines.

- 🔗 [LinkedIn](https://www.linkedin.com/in/dinesh21doifode/)
- 🐙 [GitHub](https://github.com/dinesh21doifode)
- 📧 dinesh21doifode@gmail.com

---

## License

MIT — free to use, fork, and learn from.

---

⭐ **Star this repo** if you found it useful.  
🔔 **Follow on LinkedIn** for more IoT & backend engineering content.
