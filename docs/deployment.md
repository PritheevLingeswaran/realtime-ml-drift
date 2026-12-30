# Deployment

## One host with Docker

```bash
cp .env.example .env     # then fill in the three required values
docker compose -f docker-compose.prod.yml up -d --build
curl http://127.0.0.1:8000/health/ready
```

All ports are bound to `127.0.0.1`. Put a reverse proxy with TLS in front of port 8000. Keep
`/metrics` off the public internet: like the health checks, it needs no key.

The container runs without root, with a read-only file system. Only the `state` volume is writable.

## Where events come from

| Setting | Events arrive through |
| --- | --- |
| `START_BACKGROUND_STREAM=false` (default) | `POST /score` with the `x-api-key` header |
| `START_BACKGROUND_STREAM=true` and `KAFKA_BOOTSTRAP_SERVERS` | Kafka topic `rtml.events` |

Use one of the two, not both, unless their timestamps move together. Both feed the same windows.
Topic, group and dead letter topic are set in `configs/base.yaml` under `streaming.kafka`. Create
the dead letter topic first if your broker does not create topics by itself.

## Limits you should know

**Run exactly one instance per stream.** Windows, model and drift state live in the memory of one
process. A second instance behind a load balancer would see half the events and judge them against
its own reference. To scale out, split the traffic by `entity_id` into separate deployments, each
with its own topic, consumer group and volume. Each one then detects drift on its own share.

**A restart causes a short outage.** State is saved on shutdown and every 60 seconds, and loaded
on start. During the restart, `/score` is unavailable, so callers should retry. Kafka events wait in the topic.

**A crash can lose up to 60 seconds of window history.** Kafka offsets are committed every second,
but state is saved every 60. The events were scored, but the counts and sums they added are gone.

**The first start needs time.** The service answers `warming_up` for 300 seconds of event time and
then for 1500 more events. Drift detection starts once its reference of 2000 events is filled.
The same 300 seconds apply again after a gap in traffic of more than 150 seconds. A service with
such gaps every day needs a longer `window_seconds`, or `max_gap_seconds` set to suit it.

**The first traffic becomes the definition of normal.** If it is unusual, call
`POST /admin/refresh_reference` later. That does not touch the model. To replace it, see
[Replacing the model](drift_strategy.md#replacing-the-model).

**Set `drift.raw_inputs.cycle: day` for traffic from people.** Without it, the difference between day
and night is reported as drift. Drift detection then needs a full day to learn.

**There are no Kubernetes manifests.** They could not be tested here. If you write some: one
replica, `Recreate` strategy, a volume at `/app/data/processed`, `/health/live` as liveness probe,
`/health/ready` as readiness probe and a 30 second termination grace period.

## Health checks

| Endpoint | Meaning |
| --- | --- |
| `/health/live` | The process answers. Restart it if this fails. |
| `/health/ready` | 503 while the configured stream is not connected. `model_ready` is only reported, because the model needs traffic to warm up. |

## Updating

1. Change a version in `requirements.txt` and run `make lock`.
2. Build, then run `python scripts/smoke_test_image.py <image>`.
3. Run `docker compose -f docker-compose.prod.yml up -d --build`.

The feedback file `snapshot.feedback.db` on the same volume survives all of these. It needs about 570
bytes per event, 1.1 GB with the default of 2 million, see [`fraud_model.md`](fraud_model.md#limits).

A snapshot is not used if its format, the feature list, the window size or the model settings have
changed. The service then starts clean and keeps the old file as `snapshot.json.rejected`.
