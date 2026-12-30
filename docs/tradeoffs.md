# Tradeoffs

## What we deliberately did NOT do
- No full online training loop: the model can learn from feedback, but someone starts the training and approves the result.
- No complex feature store or state backend (RocksDB/Redis): kept local for clarity.
- No Kafka dependency by default: included optional Redpanda to mirror reality.

## Consequences
- Isolation Forest is not truly online; drift is handled operationally (monitor + review).
- In-memory state is not HA. It is saved to disk and restored, but only one instance can own a
  stream, so a restart is a short outage. See deployment.md.
