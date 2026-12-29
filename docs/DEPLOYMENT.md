# Deploying consumers

`pgbus.service` (`pip install pgbus[service]`) turns a registry into a consumer process with the endpoints a platform needs: liveness, readiness, status, Prometheus metrics, a graceful shutdown hook and pause/resume of a registration. This guide shows how to run it in Kubernetes and with docker-compose. Pool sizing, PgBouncer and monitoring are in [OPERATIONS.md](OPERATIONS.md).

## The process

```python
# consumer.py
from pgbus.service import ConsumerService, ServiceSettings

from myapp.handlers import registry, build_container

if __name__ == "__main__":
    settings = ServiceSettings.load("/config/service.yaml")    # YAML, then PGBUS_ environment variables
    ConsumerService(settings, registry, state_factory=build_container).run()
```

`run()` blocks until SIGTERM, SIGINT or `POST /shutdown`. Then readiness turns false, the host stops pulling messages, in-flight handlers get `graceful_timeout_seconds` (default 30) to finish, whatever is still running is cancelled (a transactional handler rolls back; a leased handler's claim is released, so the message is retried at once elsewhere; a sub-process is killed), the API stops and the process exits with status 0. `await service.serve()` does the same inside an application that owns the event loop.

| Endpoint | Meaning |
|---|---|
| `GET /health/live` | 200 while the process works: the host has not failed and its listener task is alive (the listener reconnects by itself, so a database outage does not fail liveness). Use it for the liveness probe. |
| `GET /health/ready` | 200 once the schema version is checked and LISTEN is established, while not draining and, with `readiness_max_oldest_age_seconds`, while no consumed queue's oldest pending message has waited longer. 503 with a list of problems otherwise. |
| `GET /status` | JSON: state, whether LISTEN is up, handlers in flight, per-queue pending, scheduled, leased and retrying counts, oldest pending age, dead letters per type. |
| `GET /metrics` | Prometheus text format when `metrics: prometheus`. |
| `POST /shutdown` | Begin the graceful shutdown. |
| `POST /registrations/{queue}/{type}/pause`, `/resume` | Pause or resume a registration for every host. |

The POST endpoints require `Authorization: Bearer <shutdown_token>` when `shutdown_token` is set and are otherwise accepted from the loopback interface only, so a `preStop` hook (`curl -X POST localhost:8080/shutdown`) works without a token. The API listens on `127.0.0.1:8080` by default; in a container set `api_host: 0.0.0.0` so the kubelet's probes reach it, and set a `shutdown_token` if anything other than the pod itself can reach the port.

Readiness is about this pod being able to consume, not about traffic routing: a consumer usually has no Service in front of it. It is still worth wiring, because a rollout waits for new pods to become ready before it stops old ones, and `readiness_max_oldest_age_seconds` makes a stuck consumer visible in `kubectl get pods`. Keep liveness free of the age check: restarting a pod does not make a backlog smaller.

## Kubernetes

One Deployment per queue group: queues whose handlers have similar resource needs and scaling behaviour run together, and each group scales and is resourced on its own. Every replica consumes every queue of its group; `FOR UPDATE SKIP LOCKED` spreads the messages.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: consumer-etl
data:
  service.yaml: |
    service_name: etl
    queues: [etl, etl_reports]
    api_host: 0.0.0.0
    api_port: 8080
    graceful_timeout_seconds: 60
    readiness_max_oldest_age_seconds: 900
    metrics: prometheus
    max_workers_per_queue: 2
    lease_seconds: 60                # renewal, not lease length, keeps long handlers' claims
    handler_timeout_seconds: 3600
    subprocess_initializer: myapp.container.build_worker_state
    subprocess_finalizer: myapp.container.close_worker_state
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: consumer-etl
spec:
  replicas: 2
  selector:
    matchLabels: {app: consumer-etl}
  template:
    metadata:
      labels: {app: consumer-etl}
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
        prometheus.io/path: /metrics
    spec:
      # Longer than graceful_timeout_seconds, plus time to start the drain and stop the API.
      terminationGracePeriodSeconds: 90
      containers:
        - name: consumer
          image: registry.example.com/myapp:1.4.2
          command: ["python", "-m", "myapp.consumer"]
          env:
            - name: PGBUS_DSN                 # the bus pool; may go through PgBouncer (transaction mode)
              valueFrom: {secretKeyRef: {name: myapp-db, key: pgbouncer-dsn}}
            - name: PGBUS_LISTEN_DSN          # LISTEN needs a session: Postgres directly, or session mode
              valueFrom: {secretKeyRef: {name: myapp-db, key: direct-dsn}}
            - name: PGBUS_SHUTDOWN_TOKEN
              valueFrom: {secretKeyRef: {name: consumer-etl, key: shutdown-token}}
          ports:
            - {name: http, containerPort: 8080}
          volumeMounts:
            - {name: config, mountPath: /config}
          readinessProbe:
            httpGet: {path: /health/ready, port: http}
            periodSeconds: 10
            failureThreshold: 3
          livenessProbe:
            httpGet: {path: /health/live, port: http}
            initialDelaySeconds: 20
            periodSeconds: 20
            failureThreshold: 3
          resources:
            # isolation="fresh" handlers run one process per message: budget for the host process plus
            # max_workers_per_queue concurrent children per queue at their peak memory, and their start-up CPU.
            requests: {cpu: 500m, memory: 1Gi}
            limits: {memory: 4Gi}
      volumes:
        - name: config
          configMap: {name: consumer-etl}
```

Notes:

- Kubernetes sends SIGTERM at the start of termination; the service drains from there. `terminationGracePeriodSeconds` must exceed `graceful_timeout_seconds` with a margin, or the kubelet's SIGKILL interrupts the drain. A killed host is still safe (transactional handlers roll back, leased claims expire after `lease_seconds`), only slower to recover.
- No `preStop` hook is needed. If you add one (for example to wait for a load balancer), `curl -X POST -H "Authorization: Bearer $PGBUS_SHUTDOWN_TOKEN" localhost:8080/shutdown` starts the same drain.
- Pool connections: each replica holds up to `len(queues) * max_workers_per_queue` worker connections plus a few for sends and status queries (`pool_max_size` defaults to that plus 3), and one LISTEN connection. Multiply by the replica count when sizing `max_connections` or PgBouncer's pool.
- Sub-process handlers: `isolation="pool"` keeps `subprocess_pool_size` long-lived workers per replica; `isolation="fresh"` starts a process per message, which costs an interpreter start (hundreds of milliseconds with `spawn`) and the handler's peak memory per concurrent message. Size memory limits for the peak, and set `subprocess_max_rss_mb` for pooled workers that grow. Build per-process resources once in `subprocess_initializer` and close them in `subprocess_finalizer`.
- Long handlers: leased mode renews the claim every `lease_seconds / 3`; a host that cannot renew before the lease runs out aborts the attempt itself (`lease_lost`), so a short lease (60 s) is safe for an hour-long handler. Set `handler_timeout_seconds` above the longest legitimate run.
- Schema migrations run before the rollout, as a Job or a release step: `pgbus schema migrate "$PGBUS_DSN"`. A service refuses a schema version it does not support: it exits with `SchemaVersionMismatch` at startup, so a pod started against an old schema crash-loops visibly rather than consuming.

## docker-compose

For local runs, with Postgres:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: app
    ports: ["5432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d app"]
      interval: 2s
      retries: 30

  migrate:
    image: myapp:dev
    command: ["pgbus", "schema", "migrate"]
    environment:
      POSTGRES_URL: postgresql://postgres:postgres@postgres:5432/app
    depends_on:
      postgres: {condition: service_healthy}

  consumer:
    image: myapp:dev
    command: ["python", "-m", "myapp.consumer"]
    environment:
      PGBUS_DSN: postgresql://postgres:postgres@postgres:5432/app
      PGBUS_API_HOST: 0.0.0.0
      PGBUS_QUEUES: etl,etl_reports
    ports: ["8080:8080"]
    stop_grace_period: 60s     # longer than graceful_timeout_seconds
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health/ready')"]
      interval: 10s
      retries: 3
    depends_on:
      migrate: {condition: service_completed_successfully}
```

`docker compose stop consumer` sends SIGTERM and waits `stop_grace_period` before SIGKILL, so the consumer drains as it would in Kubernetes. The repository's own example runs the same way outside a container: `PGBUS_DSN=... python -m examples.service` with [examples/service.yaml](../examples/service.yaml).

## systemd

```ini
[Service]
ExecStart=/opt/myapp/venv/bin/python -m myapp.consumer
Environment=PGBUS_DSN=postgresql://...
KillSignal=SIGTERM
TimeoutStopSec=90
Restart=on-failure
```
