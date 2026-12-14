# Measure a performance change

[Documentation](../README.md) · [Tuning](TUNING.md) · [Metrics](../Monitoring/METRICS.md)

## Compare two worker limits

Use a Release build without a debugger. Prepare the same input for both limits. Warm up each configuration, then alternate them across several runs. Create a fresh engine for each run. Keep retry, logging and event settings identical.

For a preloaded Batch, wrap the [Batch example](../Engines/ENGINES_GUIDE.md) like this **instead of** its existing `await batch.StartAsync()`:

```csharp
var timer = System.Diagnostics.Stopwatch.StartNew();
await batch.StartAsync();
timer.Stop();
Console.WriteLine($"Execution: {timer.Elapsed.TotalMilliseconds:F1} ms");
```

This measures execution, not input preparation. For end-to-end timing, start before creating jobs and stop after consuming all results, including any buffered notifications. For an open-ended source, compare equal observation windows instead.

## Decide whether the change helped

1. Reconcile expected results, failures, cancellations and dropped inputs. A shorter run that silently lost work is not a speedup.
2. Divide successful outputs by elapsed seconds. For example, 900 successes in 3 seconds means 300 successes per second, even if retries caused more attempts. Compare median throughput across runs and report the spread.
3. For interactive workloads, timestamp each input at submission and again at completion using a monotonic clock. Sort durations and take the value at one-based rank `ceil(0.95 * count)` for p95. This includes queue time; timing only the handler does not.
4. Check whether memory stabilizes under sustained load. For a modern .NET host, use `dotnet-counters monitor --process-id <PID> --counters System.Runtime` with the dotnet-counters tool installed. Compare allocation rate, GC activity and working set. These are process-wide signals, so isolate unrelated traffic.

Record runtime, machine, input size, worker limit, queue capacity, success count, elapsed time and p95 together. Prefer the smaller worker limit if throughput is similar and tail latency is lower.

**Instrumentation can change execution.** `MeasureJobExecutionTime = true` selects the full path for Channel and Streaming. Keep it consistent in both runs; do not attribute a path change to the worker limit.
