# PyFlink: Stream Processing Workshop

Video: <https://www.youtube.com/watch?v=YDUgFeHQzJU>

Based on the [2025 stream with Zach Wilson](https://www.youtube.com/watch?v=P2loELMUUeI).

We build a real-time streaming pipeline step by step. Start with the
basics — a message broker, a producer, and a consumer — then add a
database and finally a stream processing framework.

Data source: NYC yellow taxi trip data.

What we build by the end:

```text
Producer (Python) → Kafka (Redpanda) → Flink → PostgreSQL
```

---

## Prerequisites

- Docker and Docker Compose
- [uv](https://docs.astral.sh/uv/)
- A SQL client — [pgcli](https://www.pgcli.com/) (`uvx pgcli`), DBeaver, pgAdmin, or DataGrip

Install Python dependencies:

```bash
uv sync
```

---

## Project Structure

| Folder / File                        | Purpose                                                       |
| ------------------------------------ | ------------------------------------------------------------- |
| `src/models.py`                      | Shared `Ride` dataclass + serializer/deserializer             |
| `src/producers/producer.py`          | Sends 1000 taxi trips from parquet to Kafka                   |
| `src/producers/producer_realtime.py` | Generates synthetic real-time events (~20% arrive late)       |
| `src/consumers/consumer.py`          | Reads 10 messages from Kafka, prints to console               |
| `src/consumers/consumer_postgres.py` | Reads all messages from Kafka, writes to PostgreSQL           |
| `src/job/pass_through_job.py`        | Flink job: Kafka → PostgreSQL (no aggregation)                |
| `src/job/aggregation_job.py`         | Flink job: 1-hour tumbling windows grouped by pickup location |
| `src/notebooks/`                     | Jupyter notebook versions of producer and consumer            |
| `docker-compose.yml`                 | All services: Redpanda, Redpanda Console, Flink, PostgreSQL   |
| `Dockerfile.flink`                   | Custom Flink image with Python 3.12, PyFlink, connector JARs  |
| `flink-config.yaml`                  | Flink config (increases JVM metaspace for PyFlink)            |
| `Makefile`                           | Shortcuts for build, start, stop, and job submission          |

### Two Python Environments

This project has two separate Python environments:

1. **Host** (`pyproject.toml`, managed by `uv sync`): producer/consumer scripts
   that run on your laptop. Dependencies: `kafka-python`, `pandas`, `pyarrow`,
   `psycopg2-binary`.
2. **Flink containers** (`pyproject.flink.toml`, baked into `Dockerfile.flink`):
   runs inside Docker. Only dependency: `apache-flink==2.2.0`. Connector JARs
   (Kafka, JDBC, PostgreSQL) are downloaded at image build time.

### Services and Ports

| Service                 | Host Port | What it's for                                                   |
| ----------------------- | --------- | --------------------------------------------------------------- |
| Redpanda (Kafka broker) | `9092`    | Kafka protocol — your Python scripts connect here               |
| Redpanda (internal)     | `29092`   | Kafka protocol — Flink containers connect here                  |
| Redpanda Console (UI)   | `8080`    | Web UI to browse topics, messages, consumer groups              |
| Flink JobManager (UI)   | `8090`    | Flink dashboard — monitor and cancel jobs                       |
| PostgreSQL              | `5432`    | Database                                                        |

### Networking

All services share an explicit `workshop` bridge network for reliable
DNS resolution between containers. Flink jobs use internal addresses
(`redpanda:29092`, `postgres:5432`). Host scripts use `localhost` with
the mapped ports (`localhost:9092`, `localhost:5432`).

---

## Clean Start

If you've run the workshop before and want to start fresh:

```bash
docker compose down -v
```

The `-v` flag removes the PostgreSQL data volume. Without it, your
database tables persist across restarts.

---

## Phase 1: Kafka Basics

Learn the core concepts: broker, topic, producer, consumer, serialization,
offsets, and consumer groups.

### Step 1: Start the broker and UI

We use [Redpanda](https://redpanda.com/), a Kafka-compatible broker
written in C++. It's lighter than real Kafka (no JVM, no ZooKeeper,
single binary) but implements the same protocol — any Kafka client
library works with it unchanged.

```bash
docker compose up redpanda redpanda-console -d
```

Verify:

```bash
docker compose ps
```

Open the Redpanda Console at <http://localhost:8080> — you should see
1 broker, 0 topics.

![Redpanda Console — cluster overview](docs/kafka_redpanda_overview.png)

Redpanda exposes two Kafka listeners:

| Address          | Who connects                    |
| ---------------- | ------------------------------- |
| `localhost:9092` | Your laptop (Python scripts)    |
| `redpanda:29092` | Other Docker containers (Flink) |

Why two? Kafka clients use a two-step connection: connect to a bootstrap
server, then get advertised addresses for data transfer. Inside Docker,
containers find each other by service name (`redpanda:29092`). From your
laptop, you connect via the published port (`localhost:9092`).

### Step 2: Understand the data model

Open `src/models.py`:

```python
@dataclass
class Ride:
    PULocationID: int          # pickup location
    DOLocationID: int          # dropoff location
    trip_distance: float
    total_amount: float
    tpep_pickup_datetime: int  # epoch milliseconds
```

Key functions:

- `ride_from_row(row)` — converts a pandas DataFrame row into a `Ride`
- `ride_serializer(ride)` — converts a `Ride` to JSON bytes (for producing)
- `ride_deserializer(data)` — converts JSON bytes back to a `Ride` (for consuming)

Kafka deals in raw bytes. You provide serializer/deserializer functions
so the client library handles conversion automatically.

### Step 3: Produce messages

```bash
uv run python src/producers/producer.py
```

This downloads 1000 NYC taxi trip rows and sends them to Kafka on the
`rides` topic. You'll see:

```text
Sent: Ride(PULocationID=186, DOLocationID=79, trip_distance=1.72, ...)
...
took 10.23 seconds
```

Go to the Redpanda Console <http://localhost:8080> and click **Topics** —
you'll see the `rides` topic with messages. Click into it to browse the
actual JSON payloads.

![Redpanda Console — rides topic with messages](docs/kafka_redpanda_rides_topic.png)

Key concepts:

- `bootstrap_servers=['localhost:9092']` — where the broker accepts connections
- `value_serializer` — function that converts Python objects to bytes
- `producer.send(topic_name, value=ride)` — sends one message
- `producer.flush()` — waits until all buffered messages are delivered
- **Topic auto-creation** — the broker creates the `rides` topic on first use

You can also explore the notebook version at `src/notebooks/producer.ipynb`
for a cell-by-cell walkthrough (`uv run jupyter lab`).

### Step 4: Consume messages

```bash
uv run python src/consumers/consumer.py
```

Reads 10 messages from the `rides` topic and prints them.

Check **Consumer Groups** in the Redpanda Console — you'll see
`rides-console` appear with a lag of 990 (read 10 of 1000).

Key concepts:

- `auto_offset_reset='earliest'` — start from the beginning of the topic
- `group_id='rides-console'` — Kafka tracks offsets per group; restarting
  with the same group ID continues where it left off
- `value_deserializer=ride_deserializer` — auto-converts bytes to `Ride`
  objects

### Step 5: Consume and write to PostgreSQL

Start Postgres:

```bash
docker compose up postgres -d
```

Create the target table:

```bash
uvx pgcli -h localhost -p 5432 -U postgres -d postgres
# password: postgres
```

```sql
CREATE TABLE processed_events (
    PULocationID INTEGER,
    DOLocationID INTEGER,
    trip_distance DOUBLE PRECISION,
    total_amount DOUBLE PRECISION,
    pickup_datetime TIMESTAMP
);
```

Run the Postgres consumer:

```bash
uv run python src/consumers/consumer_postgres.py
```

It reads all 1000 messages and writes them to PostgreSQL. Press Ctrl+C
after it finishes processing (it will keep waiting for new messages).

Verify:

```sql
SELECT count(*) FROM processed_events;
-- Should show 1000
```

Check **Consumer Groups** in Redpanda Console — you'll see two groups:

- `rides-console` — lag 990 (read 10, stopped)
- `rides-to-postgres` — lag 0 (read all 1000)

Both independently read all messages from the same topic. That's the key
concept: **consumer groups track their own offsets independently**.

![Redpanda Console — consumer group detail showing lag](docs/kafka_redpanda_rides_consumer_groups.png)

**Lag** is the key metric in Kafka monitoring. It tells you how far behind
a consumer is. In production, growing lag means the consumer can't keep up.

### Phase 1 Summary

| Concept            | What it means                                                           |
| ------------------ | ----------------------------------------------------------------------- |
| **Broker**         | Redpanda (Kafka-compatible) — receives, stores, delivers messages       |
| **Topic**          | Named channel (`rides`) where messages live                             |
| **Producer**       | Sends messages (serialized as JSON bytes)                               |
| **Consumer**       | Reads messages (deserialized back to Python objects)                    |
| **Consumer Group** | Kafka tracks offsets per group — different groups read independently    |
| **Offset**         | Position in the topic; `earliest` = from beginning, `latest` = new only |
| **Serialization**  | Kafka deals in raw bytes; you provide serializer/deserializer functions |

What you built:

```text
producer.py  →  Kafka (rides topic)  →  consumer.py (prints to screen)
                                     →  consumer_postgres.py (writes to DB)
```

---

## Why Flink?

Think about what the plain Python consumer approach is missing:

- **Windowing** — aggregating by time window requires custom logic
- **Checkpointing** — crash recovery means tracking offsets yourself
- **Parallelism** — scaling means managing multiple consumer instances
- **Connectors** — each destination needs custom INSERT/connection code

Flink handles all of this. The trade-off is infrastructure complexity
(JobManager + TaskManager containers), but for anything beyond simple
consume-and-write, Flink pays for itself.

---

## Phase 2: Flink — Pass-Through Job

Do the same thing the Python consumer did (Kafka → Postgres), but with
Flink. This introduces the Flink programming model before adding windowing.

### Step 1: Start the full stack

```bash
make up
```

This builds the custom Flink Docker image (first time takes a few minutes)
and starts all services: Redpanda, Redpanda Console, PostgreSQL, Flink
JobManager, Flink TaskManager.

Verify all services are running:

```bash
docker compose ps
```

You should see 5 containers all in "Up" state.

Open the Flink dashboard at <http://localhost:8090> — you should see
1 Task Manager, 15 available task slots, 0 running jobs.

![Flink dashboard — 15 task slots, no running jobs](docs/flink_dashboard.png)

> **Important:** The `processed_events` table must exist in PostgreSQL
> before submitting the Flink job. If you're starting fresh, create it now
> (see Phase 1, Step 5). The PostgreSQL volume persists data across restarts
> — you only need to create tables once unless you run `docker compose down -v`.

### Step 2: Understand the pass-through job

Open `src/job/pass_through_job.py`. It has three parts:

**Kafka source table** — declares a Flink table backed by the Kafka topic:

```sql
CREATE TABLE events (
    PULocationID INTEGER,
    DOLocationID INTEGER,
    trip_distance DOUBLE,
    total_amount DOUBLE,
    tpep_pickup_datetime BIGINT
) WITH (
    'connector' = 'kafka',
    'properties.bootstrap.servers' = 'redpanda:29092',
    'topic' = 'rides',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);
```

**PostgreSQL sink table** — declares a Flink table backed by the Postgres table:

```sql
CREATE TABLE processed_events (...) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/postgres',
    ...
);
```

**The pipeline** — a single `INSERT INTO ... SELECT`:

```sql
INSERT INTO processed_events
SELECT PULocationID, DOLocationID, trip_distance, total_amount,
       TO_TIMESTAMP_LTZ(tpep_pickup_datetime, 3) as pickup_datetime
FROM events
```

No psycopg2, no INSERT statements, no deserialization code — Flink handles
it all.

Key details:

- `redpanda:29092` not `localhost:9092` — Flink runs inside Docker
- `scan.startup.mode = 'latest-offset'` — only processes new messages
- `enable_checkpointing(10 * 1000)` — snapshots state every 10 seconds

### Step 3: Run it

Clear the table (from Phase 1 data):

```bash
uvx pgcli -h localhost -p 5432 -U postgres -d postgres -c "TRUNCATE processed_events;"
```

Submit the job:

```bash
make job
```

You'll see `Job has been submitted with JobID ...`. Check the Flink
dashboard — the job should appear under Running Jobs.

Since the job uses `latest-offset`, it waits for new messages. Send data:

```bash
uv run python src/producers/producer.py
```

Check Postgres:

```bash
uvx pgcli -h localhost -p 5432 -U postgres -d postgres -c "SELECT count(*) FROM processed_events;"
```

Should show 1000 rows. Same result as Phase 1, but Flink is handling
checkpointing, offset management, and PostgreSQL writes automatically.

---

## Phase 3: Flink — Windowed Aggregation

Count taxi trips and sum revenue by pickup location per hour using
tumbling windows. This is where Flink's value becomes clear.

### Step 1: Cancel the pass-through job

Go to the Flink dashboard (<http://localhost:8090>), click on the running
job, then click **Cancel Job** in the top right.

![Flink dashboard — running job detail with Cancel Job button](docs/flink_cancel_running_jobs.png)

> **Important:** Always cancel previous jobs before submitting new ones.
> Each job consumes task slots. Submitting the same job multiple times
> creates duplicate jobs that compete for resources.

### Step 2: Create the aggregation table

```bash
uvx pgcli -h localhost -p 5432 -U postgres -d postgres
```

```sql
CREATE TABLE processed_events_aggregated (
    window_start TIMESTAMP,
    PULocationID INTEGER,
    num_trips BIGINT,
    total_revenue DOUBLE PRECISION,
    PRIMARY KEY (window_start, PULocationID)
);
```

The `PRIMARY KEY` enables upsert behavior — when Flink sends updated
counts for the same window (due to late events), PostgreSQL updates
the existing row instead of creating a duplicate.

> **Important:** Create this table BEFORE submitting the aggregation job.
> If the table doesn't exist, the Flink TaskManager will crash and keep
> restarting. If this happens, cancel the job from the Flink dashboard,
> create the table, restart the taskmanager (`docker compose restart taskmanager`),
> then resubmit.

### Step 3: Understand the aggregation job

Open `src/job/aggregation_job.py`. The Kafka source table has two new
lines compared to the pass-through job:

```sql
event_timestamp AS TO_TIMESTAMP_LTZ(tpep_pickup_datetime, 3),
WATERMARK for event_timestamp as event_timestamp - INTERVAL '5' SECOND
```

- **Computed column** — converts epoch milliseconds to a proper timestamp
- **Watermark** — tells Flink when to publish window results; always
  5 seconds behind the latest event timestamp Flink has seen

The query uses a tumbling window (fixed-size, non-overlapping):

```sql
SELECT window_start, PULocationID,
       COUNT(*) AS num_trips,
       SUM(total_amount) AS total_revenue
FROM TABLE(
    TUMBLE(TABLE events, DESCRIPTOR(event_timestamp), INTERVAL '1' HOUR)
)
GROUP BY window_start, PULocationID
```

Three pieces working together:

| Piece                                       | What it does                                            |
| ------------------------------------------- | ------------------------------------------------------- |
| **Window** (`TUMBLE ... INTERVAL '1' HOUR`) | Defines the bucket to count into                        |
| **Watermark** (`- INTERVAL '5' SECOND`)     | Triggers when to publish results                        |
| **Upsert** (`PRIMARY KEY`)                  | Corrects results if late events arrive after publishing |

### Step 4: Run it

```bash
make aggregation_job
```

Send data:

```bash
uv run python src/producers/producer.py
```

Wait ~15 seconds for the windows to close, then check:

```bash
uvx pgcli -h localhost -p 5432 -U postgres -d postgres
```

```sql
SELECT window_start, count(*) as locations,
       sum(num_trips) as total_trips,
       round(sum(total_revenue)::numeric, 2) as revenue
FROM processed_events_aggregated
GROUP BY window_start
ORDER BY window_start;
```

You'll see the taxi trips grouped into 1-hour windows — something that
would require significant custom code with a plain Python consumer.

### Step 5: See late events and upserts live

To see watermarks and upserts in action, use the real-time producer:

```bash
uv run python src/producers/producer_realtime.py
```

~20% of events are sent with timestamps 3-10 seconds in the past. Run
the aggregation query repeatedly — you'll see the counts increase as
late events update existing window rows via the PRIMARY KEY.

Press Ctrl+C to stop the real-time producer.

---

## Deeper Concepts

### Offset modes

| Mode              | Behavior                            | Use case                        |
| ----------------- | ----------------------------------- | ------------------------------- |
| `latest-offset`   | Only new messages after job starts  | Production real-time processing |
| `earliest-offset` | Everything from the beginning       | Backfilling or restating data   |
| `timestamp`       | Start from a specific point in time | Recovering from failures        |

Checkpoints are scoped to a job instance. If you cancel and resubmit,
it's a new job — previous checkpoints are gone. With `earliest-offset`,
the new job reprocesses everything.

### Window types

**Tumbling windows** — fixed-size, non-overlapping. Every event belongs
to exactly one window.

```text
|  Window 1  |  Window 2  |  Window 3  |
|  1 hour    |  1 hour    |  1 hour    |
```

Use case: trips per hour, daily revenue summaries.

**Sliding windows** — fixed-size, overlapping. An event can belong to
multiple windows.

```text
|--- Window 1 (1 hour) ---|
      |--- Window 2 (1 hour) ---|
            |--- Window 3 (1 hour) ---|
      <- 15 min slide ->
```

```sql
HOP(TABLE events, DESCRIPTOR(event_timestamp), INTERVAL '15' MINUTE, INTERVAL '1' HOUR)
```

Use case: peaks/valleys, moving averages, surge detection.

**Session windows** — dynamic windows based on inactivity gaps.

```text
|--events--| gap |--events------| gap |--events--|
| Session 1|     |  Session 2   |     | Session 3|
```

Use case: grouping user behavior (e.g., browsing sessions).

### Checkpointing

`enable_checkpointing(10 * 1000)` snapshots Kafka offsets and in-flight
data every 10 seconds. If the job crashes, it resumes from the last
checkpoint. Trade-off: frequent checkpoints = more resilience but higher
overhead. 10 seconds is a reasonable default.

### Gotchas

**NaN in JSON** — Flink's JSON deserializer rejects `NaN` values
(which Python's `json.dumps` produces for `float('nan')`). Convert
`NaN` to `null`/`None` in your producer before sending.

**Single-partition topics** — if your Kafka topic has only 1 partition,
set `env.set_parallelism(1)` in your Flink job. With higher parallelism,
idle consumer subtasks prevent the watermark from advancing and windows
never close.

**Flink jobs are continuous** — streaming jobs don't finish like batch
jobs. After submitting, wait for results to appear in PostgreSQL, then
cancel the job from the Flink dashboard when done.

**Create tables before submitting jobs** — if the target PostgreSQL
table doesn't exist, the Flink TaskManager crashes and enters a
restart loop. Always create tables first. If you hit this, cancel the
job, create the table, run `docker compose restart taskmanager`, then
resubmit.

### When do you actually need streaming?

Ask: is something going to happen in real time on the other side?

- Automated process acts on data immediately → streaming
- Human looks at a dashboard → micro-batch (every 15 min / hourly)
  is usually enough and far simpler to maintain

A streaming job runs 24/7. If it breaks at 3 AM, someone needs to fix it.

---

## Quick Reference

### Commands

```bash
# Install Python dependencies
uv sync

# Start everything (builds Flink image on first run)
make up

# Stop and remove all containers
make down

# Stop and remove containers AND data volumes (full reset)
docker compose down -v

# Submit Flink pass-through job
make job

# Submit Flink aggregation job
make aggregation_job

# Send 1000 taxi trips to Kafka
uv run python src/producers/producer.py

# Send real-time synthetic events (Ctrl+C to stop)
uv run python src/producers/producer_realtime.py

# Read 10 messages from Kafka
uv run python src/consumers/consumer.py

# Read all messages, write to PostgreSQL
uv run python src/consumers/consumer_postgres.py

# Connect to PostgreSQL
uvx pgcli -h localhost -p 5432 -U postgres -d postgres
# password: postgres
```

### Web UIs

| UI               | URL                     |
| ---------------- | ----------------------- |
| Redpanda Console | <http://localhost:8080> |
| Flink Dashboard  | <http://localhost:8090> |

### Troubleshooting

**Port already allocated** — another service is using the port. Check
with `lsof -iTCP -sTCP:LISTEN -P -n | grep :PORT`. Either stop the
conflicting service or change the port mapping in `docker-compose.yml`.

**Flink job stuck in RESTARTING** — usually means the target PostgreSQL
table doesn't exist. Create the table, then cancel the job from the
Flink dashboard, restart the taskmanager (`docker compose restart taskmanager`),
and resubmit.

**Redpanda Console can't connect (DNS error)** — run `docker compose down`
then `docker compose up ... -d` to ensure all containers join the same
network.

**Aggregation query returns 0 rows** — windows take ~15 seconds to close
after the producer finishes. Wait and retry. Also check the Flink
dashboard to confirm the job status is RUNNING (not RESTARTING).

**Multiple Flink jobs running** — each `make job` or `make aggregation_job`
submits a new job. Cancel old jobs from the Flink dashboard before
submitting new ones to avoid resource conflicts.

**Recreating a topic** — if a topic has duplicate or bad data, delete
and recreate it:

```bash
docker compose exec redpanda rpk topic delete <topic-name>
docker compose exec redpanda rpk topic create <topic-name>
```

---

## Resources

- [Workshop video](https://www.youtube.com/watch?v=YDUgFeHQzJU)
- [2025 stream with Zach Wilson](https://www.youtube.com/watch?v=P2loELMUUeI)
- [Redpanda docs](https://docs.redpanda.com/)
- [PyFlink docs](https://nightlies.apache.org/flink/flink-docs-release-2.2/)
