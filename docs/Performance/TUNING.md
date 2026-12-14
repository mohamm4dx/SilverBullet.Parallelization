# Tune concurrency and buffering

[Documentation](../README.md) · [Measure a change](MEASUREMENT.md) · [API reference](../Engines/API_REFERENCE.md)

Start with the symptom. Change one setting at a time and keep the input and success criteria fixed.

## More workers stopped helping

- **CPU work:** compare one worker with a small set of higher limits up to the available processor count. If throughput flattens while latency rises, keep the lower limit.
- **Network or database work:** check connection pool waits, rate limits and retries first. More workers can spend more time waiting without completing more jobs. A per-request worker limit is not a server-wide limit.
- **Pipeline:** time each stage. If one stage is saturated, adding workers upstream can increase buffering without improving final output.

## Memory grows while the producer runs

For a Channel producer that must keep every item, start consumers before feeding the channel. Await each `EnqueueAsync` instead of creating a task for every input. Call `CompleteAdding()` after the last producer finishes. See the [engine examples](../Engines/ENGINES_GUIDE.md).

```csharp
var options = new ChannelParallelizerOptions
{
    MaxDegreeOfParallelism = 4,
    Capacity = 32
};
```

These are example limits, not recommended defaults. `Capacity` bounds waiting items, not running jobs, retained results or bytes. If each queued job retains a distinct 1 MiB buffer, 32 queued jobs alone can retain 32 MiB. Prefer queuing a lightweight identifier and loading the payload in the worker.

To limit waiting **and** running work, use `Backpressure = new BackpressurePolicy(32)` with async writes. The default blocking policy waits for a slot. Do not mix in synchronous writes or `TryEnqueue`; they bypass slot acquisition. Do not use a dropping strategy when every input matters.

## UI or logging takes longer than the work

First compare with per-item logging disabled. For UI progress, [sample counters on a timer](../Integration/APPLICATIONS.md#wpf). If every result matters, use [batched events](../Engines/API_REFERENCE.md#batch-event-delivery) and count entries, not callbacks. Larger batches reduce callback frequency but can delay display. Check the final partial batch too.

If memory still grows, check retained results and event subscriptions before introducing [object pools](OBJECTPOOL.md). Pooling cannot free objects that callers still hold.
