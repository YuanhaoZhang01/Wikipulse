# Local demo implementation plan

The approved goal is to run WikiPulse on this Windows computer with minikube, Strimzi Kafka, PostgreSQL, Python workers, a FastAPI dashboard and KEDA.

1. Prepare Docker, kubectl, minikube and Helm. Install pinned Strimzi and KEDA releases in a dedicated minikube profile. A Windows restart may be needed for WSL.
2. Preserve the existing five-message producer entry point. Add configurable continuous ingestion, recorded JSONL output and accelerated replay with unique replay IDs and current timestamps.
3. Store each event in PostgreSQL before committing its Kafka offset. Use an event-ID primary key so replay after a worker failure cannot double-count. Preserve compatibility with existing five-field messages.
4. Expose recent edits, five-minute trends, bot share, anomaly results and Kafka consumer lag in a live dashboard. Train Isolation Forest on recent real edit-size features, with explicit rule-based fallback during warmup.
5. Package the app as one image with different entry points. Deploy PostgreSQL with a PVC, use three Kafka partitions and scale the worker group from one to three replicas with KEDA.
6. Provide startup, stop/resume, recording, replay and event-verification commands. Include a Helm chart and GitHub Actions image build.
7. Verify parsing, replay identity, deduplication, offset commit ordering, database aggregates, application endpoints and manifests. Run real end-to-end, recovery and scaling demonstrations once the container engine is available.

New code contains no comments. Changes stay on feature/local-demo. No push or merge is part of this work.

## Verified on December 1, 2026

Docker and WSL are installed. The dedicated minikube cluster is running.
All 16 tests pass with PostgreSQL integration enabled.
Kafka-to-database ingestion and browser rendering were verified with live Wikimedia events.
Recovery and exact unique counts were verified for replay runs 5ed0c69bae22 (2,082 events) and 77396ae37e8d (5,535 events).
KEDA scaled consumers to three replicas and back to one.
Replay now waits for its container to start, ignores an incomplete trailing recording line, handles out-of-order timestamps and limits classroom snapshots to the latest 1,000 events.
The dashboard has a title filter for finding a manual Sandbox edit.
Manual external editing and a backup presentation recording remain user-operated steps.
