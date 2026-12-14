# SilverBullet.Parallelization guides

Start with [installation and the first batch](../README.md#installation). The examples use C# and the `SilverBullet.Parallelization` namespace. Pick an input model first, then add only the controls you need.

| I want to… | Start here |
| --- | --- |
| Process a fixed list and retry transient errors | [Batch](Engines/ENGINES_GUIDE.md#batch) |
| Accept work from several producers | [Channel](Engines/ENGINES_GUIDE.md#channel) · [Backpressure](Engines/API_REFERENCE.md#channel-and-streaming-buffers) |
| Read an async stream as it arrives | [Streaming](Engines/ENGINES_GUIDE.md#streaming) |
| Move urgent pending jobs ahead | [Priority](Engines/ENGINES_GUIDE.md#priority) |
| Transform items through typed steps | [Pipeline](Engines/ENGINES_GUIDE.md#pipeline) · [Stage settings](Engines/ENGINES_GUIDE.md#pipeline-settings) |
| Run one synchronous operation off the caller thread | [ThreadManagedWorker](Engines/ENGINES_GUIDE.md#threadmanagedworker) |
| Delay, pause, stop or cancel work | [Lifecycle](Engines/API_REFERENCE.md#lifecycle) |
| Reduce callbacks or collect failures | [Result events and batching](Engines/API_REFERENCE.md#results-and-errors) |
| Count business outcomes or subscribe to changes | [Metrics and observers](Monitoring/METRICS.md) |
| Show UI progress or handle HTTP cancellation | [WPF](Integration/APPLICATIONS.md#wpf) · [ASP.NET Core](Integration/APPLICATIONS.md#aspnet-core) · [Other UI frameworks](Integration/APPLICATIONS.md#other-ui-frameworks) |
| Limit workers, queued work and callbacks | [Performance tuning](Performance/TUNING.md) |
| Compare throughput, latency and memory | [Measurement](Performance/MEASUREMENT.md) |
| Reuse temporary objects safely | [Object pools](Performance/OBJECTPOOL.md) |

## Protect a slow dependency

This console example simulates a transient read failure without requiring a server. Input 1 fails once, then succeeds. Input 2 succeeds immediately. Expect one retry and two successful outputs, in either order.

```csharp
using System;
using System.IO;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

using var batch = ParallelizerFactory.CreateBatch<int, int>(new BatchParallelizerOptions
{
    MaxDegreeOfParallelism = 2,
    JobTimeout = TimeSpan.FromSeconds(5),
    RetryPolicy = new RetryPolicy(2)
    {
        ShouldRetry = error => error is IOException,
        Delay = attempt => TimeSpan.FromMilliseconds(100 * attempt)
    },
    RateLimit = new RateLimitPolicy(3, TimeSpan.FromSeconds(1)),
    CircuitBreaker = new CircuitBreakerPolicy(5, TimeSpan.FromSeconds(30))
});
batch.JobRetrying += (_, e) => Console.WriteLine($"Retry {e.RetryIndex} for {e.Input}");
batch.JobSucceeded += (_, r) => Console.WriteLine($"Read {r.Output}");
batch.JobFailed += (_, e) => Console.Error.WriteLine(e.Exception.Message);
foreach (int id in new[] { 1, 2 })
    batch.Enqueue(JobContainer<int, int>.Create(id, async (key, ctx) =>
    {
        await Task.Delay(25, ctx.CancellationToken);
        if (key == 1 && !ctx.ContainsMetadata("tried"))
        {
            ctx.SetMetadata("tried", true);
            throw new IOException("Temporary read failure");
        }
        return key;
    }));
await batch.StartAsync(new RelativeTimeCondition(TimeSpan.FromMilliseconds(100)));
```

- **Concurrency** limits simultaneous workers. **Rate limiting** controls how often attempts can start. Retries also consume permits. **Backpressure** bounds outstanding input when a producer outruns consumers.
- **Timeout** is cooperative. Here the job budget spans retries, so leave room for delays. Only retry operations that are safe to repeat. The exception filter is illustrative: not every I/O failure is transient.
- **Circuit breaker** protects a failing dependency across jobs on this engine. This sample never reaches the threshold. With five consecutive recorded failures it opens; the default action rejects work while open. See [policy and timeout differences](Engines/API_REFERENCE.md#common-options).
- **Scheduling** delays this run by 100 ms. Remove the condition to start immediately. To control an active run, save `var run = batch.StartAsync();`, call `batch.Pause()` or `batch.Resume()` from controls, then `await run;` before disposal. Pausing does not interrupt active I/O.

## Tune one limit at a time

Start with the default Batch worker pool. For CPU-heavy work compare against the processor count. For I/O increase concurrency gradually while watching latency and errors, not just throughput. Compare the same input after warm-up. Keep a fixed cap if the downstream service has a hard limit.

For longer workloads, try `ExecutionMode = BatchExecutionMode.ThroughputAdaptive` with `AdaptiveConcurrency = new AdaptiveConcurrencyPolicy(1, 8)` and `MaxDegreeOfParallelism = 8` in the Batch options. A tiny run may finish before sampling. For CPU-based adjustment use `CpuAdaptive` with `MinDegreeOfParallelism` and `MaxDegreeOfParallelism`. See [execution modes](Engines/API_REFERENCE.md#batch-options) before choosing dedicated threads or unbounded tasks.

## Troubleshooting

- **Channel never finishes:** start readers before filling a bounded queue. Finish all writers, call `CompleteAdding()` even on producer failure, and observe the run task. Cancel blocked producers if consumers fail.
- **Results look out of order:** workers complete independently. Carry the original index as input and write each result to a distinct slot, as in the HTTP example.
- **Completed with missing outputs:** inspect `JobFailed`, skipped items and dropped writes. With event batching, allow pending buffers to flush before reading final counts.
- **No live percentage:** verify the engine maintains a total. Use [outcome counters](Monitoring/METRICS.md) and show an indeterminate indicator for open-ended input.
- **Cancellation seems slow:** forward the job token to I/O. Check [execution paths](Engines/API_REFERENCE.md#timeouts-and-pauses) and [Pipeline shutdown](Engines/ENGINES_GUIDE.md#pipeline-failures-and-shutdown) before assuming a timeout stops a delegate.
