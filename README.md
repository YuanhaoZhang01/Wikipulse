# Wikipulse
Real-time analytics for Wikipedia edits using Kafka and Kubernetes.

## Full local demo on Windows

The full demo runs in a dedicated minikube profile named `wikipulse`.
Install Docker Desktop with the WSL 2 backend, complete any requested Windows restart, then start Docker Desktop and wait until its engine is running.
Allow Docker at least 8 GB of memory and four CPUs.

From PowerShell in this repository:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/install-tools.ps1
powershell -ExecutionPolicy Bypass -File scripts/start-demo.ps1
```

The tools are already downloaded on the development computer, so the first command can be skipped there.
The startup script installs Strimzi 0.49.1 with Kafka 4.1.1, KEDA 2.18.1, PostgreSQL and the WikiPulse app.
It builds the application image inside minikube and waits for the application to start.
Its final command keeps the dashboard available at http://127.0.0.1:8000.
Leave that terminal open. Use a second terminal for demo commands.

The Helm chart generates a database password on first install and reuses it on upgrades.
The PostgreSQL PVC stores events and a separate PVC stores real edit recordings.
The deployment uses plaintext Kafka inside the local cluster.

### Live data

Open the dashboard and wait for the first edits.
It shows five-minute page trends, bot share, activity by wiki, suspicious edits, stored event count and Kafka lag.
Use the page-title filter above the latest edits table to find a Sandbox edit without losing it in the live feed.
The worker count is the number of worker hostnames that wrote records in the last 30 seconds.
Use the Kubernetes replica count to demonstrate actual scaling.
Each consumer commits its Kafka offset only after the database insert succeeds.
The event-ID primary key makes repeated delivery safe for database counts.
Legacy five-field events are accepted, with edit-size detection marked unavailable.

The producer records acknowledged real events to `/data/edits.jsonl`.
Let it collect several minutes of data before replay:

```powershell
./scripts/demo.ps1 recording
./scripts/demo.ps1 status
```

### Stop and recover consumers

```powershell
./scripts/demo.ps1 pause
```

This tells KEDA to pause scaling and set the consumer deployment to zero.
The producer continues running. Observe the dashboard backlog increasing.

```powershell
./scripts/demo.ps1 resume
```

Observe the backlog draining. To demonstrate an abrupt worker crash after recovery:

```powershell
./scripts/demo.ps1 crash
```

This force-deletes only consumer pods in the dedicated demo context.
Kubernetes replaces them. Use a bounded replay run and the verification command below to check event completeness.

### Replay and verify

```powershell
./scripts/demo.ps1 replay
```

The Job takes the latest 1,000 complete records from the real recording and replays them three times at 20x the recorded timestamp speed.
Late source events do not add extra waiting when timestamps move backward.
Fresh event IDs and timestamps keep replay separate from the original events and visible in current windows.
The original event ID and timestamp remain in the replay payload.
Record the run ID and confirmed event count printed by the replay Job.

In another terminal:

```powershell
./.tools/kubectl.exe get deployments,hpa -n kafka -w
```

KEDA scales the consumer group between one and three replicas based on Kafka lag.
The demo intentionally adds 50 ms of processing delay per event to make backlog and scaling visible.
Actual scaling depends on the recorded load. Increase the recording duration if the backlog remains small.
After lag reaches zero, verify the exact replay count:

```powershell
./scripts/demo.ps1 verify -RunId REPLACE_WITH_RUN_ID -Expected REPLACE_WITH_CONFIRMED_COUNT
```

A zero exit code requires an exact match between acknowledged replay events and unique database records.
For a controlled recovery test, pause consumers, run a replay, resume consumers, wait for lag zero and then verify that replay.

### Detection

Consumers flag large deletions during warmup.
After at least 100 recent events with edit-size features are available, each consumer trains an Isolation Forest and refreshes it every 30 seconds.
Features include old and new page sizes, absolute change, relative change and bot status.
The dashboard identifies the detector used. An unusual edit is a review candidate.

### Tests and deployment

```powershell
./.venv/Scripts/python.exe -m unittest discover -s tests
./.tools/helm.exe lint charts/wikipulse
```

Set `TEST_DATABASE_URL` to a disposable PostgreSQL test database to run database integration tests.
Those tests create and remove their own schemas. The CI workflow provides a PostgreSQL service.
The Helm chart is in `charts/wikipulse`. Kafka manifests are in `k8s/kafka`.
GitHub Actions runs tests, validates the Helm chart and builds the application image.

For a classroom demo, start the cluster and collect data before presenting.
Show live events, pause consumers, show growing lag, resume, replay a spike and verify the replay count.
Perform a manual Wikipedia Sandbox edit only with your own logged-in account and confirm its exact title appears.
Keep a screen recording of a successful full run as backup.

### Current verification status

Verified locally on December 1, 2026 using Docker Desktop, minikube and real Wikimedia edits:

- All 16 tests pass, including PostgreSQL integration tests in an isolated test database.
- Strimzi Kafka, PostgreSQL, continuous ingestion, consumers, dashboard and KEDA run in the local cluster.
- A paused-consumer and forced-pod-termination test recovered all 2,082 acknowledged replay events.
- A second replay recovered all 5,535 acknowledged events. KEDA scaled consumers to three replicas and back to one when backlog drained.
- The dashboard was opened and visually inspected with real events.

The Wikipedia Sandbox edit must be performed manually with a team member's account.
A backup screen recording remains a presentation preparation step.

## Run the producer on Windows

Install Python 3.9 or newer, then run these commands in PowerShell from the repository folder:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:KAFKA_BOOTSTRAP_SERVERS = "YOUR_KAFKA_HOST:PORT"
.\.venv\Scripts\python.exe producer.py
```

Replace the bootstrap address with one reachable from the computer running the script.
The Kafka topic must already exist. The default topic is `wiki-edits`; override it with `KAFKA_TOPIC`.
This prototype uses a plaintext Kafka connection without authentication.

The producer sends five real Wikipedia edits as JSON and prints each event only after Kafka confirms delivery.
Each event contains `event_id`, `wiki`, `title`, `timestamp`, and `is_bot`.
Kafka delivery failures, stream errors, or a stream ending before five edits produce a nonzero exit status.


## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run the consumer

The consumer reads JSON edit events from the `wiki-edits` topic and prints each event's `event_id` and `title`, with its partition and offset.

```bash
export KAFKA_BOOTSTRAP_SERVERS=<kafka-host:port>
python consumer.py
```

Optional: `KAFKA_TOPIC` (default `wiki-edits`) and `KAFKA_GROUP_ID` (default `wikipulse-consumers`).
Press Ctrl+C to stop. The consumer commits each message's offset after processing.
When `DATABASE_URL` is configured, the database insert must succeed before the offset is committed.
Without `DATABASE_URL`, the standalone consumer prints messages and commits their offsets.

Each message must be a JSON object with these fields:

```json
{"event_id": "test-1", "wiki": "enwiki", "title": "Sample edit", "timestamp": 1794528834, "is_bot": false}
```

Messages that are not valid JSON or are missing a field are skipped and logged to stderr.
