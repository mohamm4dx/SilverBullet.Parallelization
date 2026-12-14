# Metrics and progress

[Documentation](../README.md) · [WPF and ASP.NET Core](../Integration/APPLICATIONS.md) · [Pipeline stages](../Engines/ENGINES_GUIDE.md#stage-events-and-metrics)

Choose the number that answers your question. **Processed** means work advanced, not necessarily that it produced a usable result. For example, an import can finish with two valid rows and one error. Of those two, only one might meet a business rule.

## Count outcomes and classify results

Use this as `Program.cs` in the [console project](../../README.md#installation). It demonstrates three independent measurements: engine activity, accepted results and a value read on demand.

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

using var batch = ParallelizerFactory.CreateBatch<string, int>(new BatchParallelizerOptions
{
    MaxDegreeOfParallelism = 2,
    MeasureJobExecutionTime = true,
    ResultEvaluator = new QuantityEvaluator()
});
int failed = 0;
batch.JobSucceeded += (_, result) =>
{
    batch.Metrics.Custom["Parsed"].Increment();
    Console.WriteLine($"{result.Input}: {result.ExecutionTime.TotalMilliseconds:F2} ms");
};
batch.JobFailed += (_, _) => Interlocked.Increment(ref failed);
batch.OptionalMetrics.RegisterMetric("Rejected", () => Volatile.Read(ref failed),
    MetricCategory.Custom, unit: "rows");

foreach (var text in new[] { "12", "bad", "0" })
    batch.Enqueue(JobContainer<string, int>.Create(text,
        (row, _) => new ValueTask<int>(int.Parse(row))));

await batch.StartAsync();
var m = batch.Metrics;
Console.WriteLine($"{batch.State.Status}: {m.ProcessedCount} processed in {m.Elapsed}");
Console.WriteLine($"Parsed: {m.Custom["Parsed"].Value}, positive: {m.Custom["Positive"].Value}");
if (batch.OptionalMetrics.TryGetValue<int>("Rejected", out var rejected))
    Console.WriteLine($"Rejected: {rejected}");
batch.OptionalMetrics.UnregisterMetric("Rejected");

sealed class QuantityEvaluator : IResultEvaluator
{
    public void Evaluate(object result, DynamicMetricsRegistry customMetrics)
    {
        if (result is int quantity && quantity > 0)
            customMetrics["Positive"].Increment();
    }
}
```

Expect **2 parsed, 1 positive, 1 rejected**. Output order and timings vary. The positive row is already included in the parsed count. Do not add these counters together.

- Use `Custom` for a counter owned by this run. `Increment(amount)` adds a delta; `SetValue(value)` replaces the reading. Use stable names, not one key per row. Run startup resets counters.
- Use `ResultEvaluator` to reuse a classification rule across runs. It receives non-null successful outputs, not exceptions. Keep it fast, thread-safe and non-throwing. Use result events instead when you need the input too.
- Use `OptionalMetrics` for values owned elsewhere, such as queue length. The provider runs when queried; registration does not start a sampler. Use the registered type when reading. `GetMetricNames(MetricCategory.Custom)` lists matching names; `GetMetadata(name)` describes the unit. Remove providers that capture objects you no longer need.

## Build a progress display

| Question | Read | Interpretation |
| --- | --- | --- |
| How far along is a known batch? | `m.Progress` | Format as `P0` for text or multiply by 100 for a 0–100 bar. Without a positive total it returns zero; show a spinner instead. |
| How many succeeded or failed? | `JobSucceeded`, `JobFailed` | Count separately. With [event batching](../Engines/API_REFERENCE.md#batch-event-delivery), add the collection sizes, not the number of callbacks. |
| How busy is the run? | `m.CPM`, `m.Elapsed` | CPM counts ticks in a rolling minute. A short run has not filled the window. Elapsed is engine time, not a sum of concurrent job timings. |
| When will it finish? | `m.Remaining`, `m.ETA` | Only display estimates with a reliable total and nonzero rate. Hide them after completion. |
| Is the dependency unstable? | `JobRetrying`, `JobFailed` | Log the retry index and exception type. `RetriedCount` can include failures for which no retry ran. Pipeline uses `RetryPolicy.OnRetryAsync`. |

`SkippedCount` is the configured skip, not a measurement of rows actually skipped. Don't call `Tick()` to refresh a display: it increments the count. Streaming does not maintain processed totals, and Channel totals depend on the write and execution paths. Use outcome counts for these engines. For Pipeline compare stage counts, failures and latency; do not sum stage counts as completed jobs.

## Observe changes

For a dashboard, read counters on a timer and take one final reading after the run. `MetricsProgress` reports at completion, not periodically. `JobProgress` only reports where the engine emits progress. `PropertyChanged` is not raised on every tick.

For a reusable listener, add this type at the end of `Program.cs`:

```csharp
sealed class RunObserver : IMetricsObserver
{
    public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
    {
        if (propertyName == nameof(ExecutionMetrics.EndTime))
            Console.WriteLine("End time changed");
    }
    public void OnMetricsSnapshot(IObservableMetrics metrics) =>
        Console.WriteLine($"Processed: {metrics.ProcessedCount}");
}
```

Replace the single `await batch.StartAsync();` above with this block. `NotifyObservers()` explicitly requests a snapshot callback; subscribing does not create a timer.

```csharp
var listener = new RunObserver();
batch.Metrics.Subscribe(listener);
try
{
    await batch.StartAsync();
    batch.Metrics.NotifyObservers();
}
finally { batch.Metrics.Unsubscribe(listener); }
```

Callbacks may run concurrently. Copy scalar readings before posting them to another thread; a reference to the metrics object is not an immutable history record.
