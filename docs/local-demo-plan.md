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
