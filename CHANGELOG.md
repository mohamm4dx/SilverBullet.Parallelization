# Changelog

## 1.0.0 — 2026-12-13

Initial release for .NET 11 and .NET Standard 2.1.

### Added

- Batch, Channel, Streaming, Priority and Pipeline engines, plus `ThreadManagedWorker` for a single background operation.
- CPU- and throughput-adaptive execution modes for Batch, bounded channels and priority scheduling policies.
- Typed pipeline steps with optional per-stage metrics.
- Retry, rate limiting, circuit breaking and backpressure policies.
- Job result and error events, optional event batching, execution metrics and custom counters.
- Reusable object, list and cancellation token source pools.
