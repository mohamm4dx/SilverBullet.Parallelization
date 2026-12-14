# Engine examples

[All guides](../README.md) · [Choose an engine](../../README.md#choose-an-engine) · [API reference](API_REFERENCE.md) · [Metrics](../Monitoring/METRICS.md) · [Applications](../Integration/APPLICATIONS.md)

Each example is a standalone `Program.cs`. Follow the [installation instructions](../../README.md#installation) once, then run each example with `dotnet run -c Release`.

## Batch

**Retry a transient failure.** Input 2 fails on its first attempt. A flag in its `JobContext` survives the retry without affecting other jobs.

```csharp
using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

using var batch = ParallelizerFactory.CreateBatch<int, int>(new BatchParallelizerOptions
{
    MaxDegreeOfParallelism = 2,
    RetryPolicy = new RetryPolicy(1)
    {
        ShouldRetry = ex => ex is TimeoutException,
        Delay = _ => TimeSpan.FromMilliseconds(20)
    }
});

var results = new ConcurrentDictionary<int, int>();
batch.JobRetrying += (_, e) => Console.WriteLine($"Retry {e.RetryIndex} for {e.Input}");
batch.JobSucceeded += (_, e) => results[e.Input] = e.Output;
batch.JobFailed += (_, e) => Console.Error.WriteLine($"{e.Input}: {e.Exception.Message}");

foreach (var n in new[] { 1, 2, 3 })
{
    batch.Enqueue(JobContainer<int, int>.Create(n, async (value, context) =>
    {
        await Task.Delay(10, context.CancellationToken);
        if (value == 2 && !context.ContainsMetadata("attempted"))
        {
            context.SetMetadata("attempted", true);
            throw new TimeoutException();
        }
        return value * 10;
    }));
}

await batch.StartAsync();
Console.WriteLine($"Received {results.Count} results");
```

Expect `Retry 1 for 2` followed by `Received 3 results`. If inputs can repeat, use a unique key or a collection that keeps duplicates. Retry only operations that are safe to repeat.

[Batch execution modes](API_REFERENCE.md#batch-options)

## Channel

**Feed a bounded queue.** Start consumers before writing. Otherwise the producer can wait for space before any consumer has a chance to read.

```csharp
using System;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

using var channel = ParallelizerFactory.CreateChannel<string, int>(new ChannelParallelizerOptions
{
    Capacity = 2,
    MaxDegreeOfParallelism = 2
});
channel.JobSucceeded += (_, e) => Console.WriteLine($"{e.Input}: {e.Output}");
channel.JobFailed += (_, e) => Console.Error.WriteLine(e.Exception.Message);

Task run = channel.StartAsync();
try
{
    foreach (var word in new[] { "red", "green", "blue" })
    {
        var job = JobContainer<string, int>.Create(word, (text, _) => new ValueTask<int>(text.Length));
        await channel.EnqueueAsync(job);
    }
}
finally
{
    channel.CompleteAdding();
    await run;
}
```

Expect `red: 3`, `green: 5` and `blue: 4` in any order. The `finally` block closes the writer even if a producer fails. With multiple producers, wait for all of them before calling `CompleteAdding()` once. Awaiting `run` first can leave the consumers waiting for more input.

[Buffer capacity and backpressure](API_REFERENCE.md#channel-and-streaming-buffers)

## Streaming

**Read an async source.** The work function receives a `CancellationToken` directly. This example limits the number of items in flight so the producer cannot run far ahead of the workers.

```csharp
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

static async IAsyncEnumerable<int> ReadIds()
{
    for (int id = 1; id <= 3; id++)
    {
        await Task.Yield();
        yield return id;
    }
}

using var stream = ParallelizerFactory.CreateStreaming<int, string>(
    ReadIds(),
    async (id, token) =>
    {
        await Task.Delay(10, token);
        return $"Record {id}";
    },
    new StreamingParallelizerOptions
    {
        MaxDegreeOfParallelism = 2,
        Backpressure = new BackpressurePolicy(2)
    });

stream.JobSucceeded += (_, e) => Console.WriteLine(e.Output);
stream.JobFailed += (_, e) => Console.Error.WriteLine(e.Exception.Message);
await stream.StartAsync();
```

Expect `Record 1`, `Record 2` and `Record 3` in any order. Ending the sequence ends input automatically. For a synchronous source, see the [constructor alternative](API_REFERENCE.md#create-an-engine).

## Priority

**Promote a pending job.** `Report` starts with a lower priority than `Export`. Use one worker and a strict policy to make the change visible.

```csharp
using System;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

static JobContainer<string, string> MakeJob(string name) =>
    JobContainer<string, string>.Create(name, (text, _) => new ValueTask<string>(text));

using var queue = ParallelizerFactory.CreatePriority<string, string>(new PriorityParallelizerOptions
{
    MaxDegreeOfParallelism = 1,
    Priority = PriorityPolicy.CreateStrict()
});
queue.JobSucceeded += (_, e) => Console.WriteLine(e.Output);
queue.JobFailed += (_, e) => Console.Error.WriteLine(e.Exception.Message);

var report = MakeJob("Report");
queue.Enqueue(report, priority: 1);
queue.Enqueue(MakeJob("Export"), priority: 5);
queue.UpdatePriority(report, newPriority: 9);
await queue.StartAsync();
```

`Report` runs before `Export`. With multiple workers, [priority](API_REFERENCE.md#priority-options) affects selection, not completion order. Updating a priority does not interrupt a running job.

## Pipeline

**Process each item in stages.** Parse a string, double the number and print the result. Different stages can work on different items at the same time.

```csharp
using System;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

var options = new PipelineParallelizerOptions
{
    MaxDegreeOfParallelism = 2,
    StageBufferCapacity = 8,
    EnableStageMetrics = true,
    MeasureJobExecutionTime = true
};

using var pipeline = PipelineFactory
    .Create<string, int>(text => Task.FromResult(int.Parse(text)), options)
    .AddStep(number => Task.FromResult(number * 2))
    .Build(new[] { "3", "5", "7" }, number =>
    {
        Console.WriteLine($"Result: {number}");
        return Task.CompletedTask;
    });

pipeline.JobFailed += (_, e) => Console.Error.WriteLine($"{e.Input}: {e.Exception.Message}");
await pipeline.StartAsync();

foreach (var stage in pipeline.GetAllStageMetrics().Values)
    Console.WriteLine($"{stage.StageName}: {stage.ItemsProcessed} processed, {stage.ItemsFailed} failed");
```

Expect 6, 10 and 14 in any order, followed by a summary for each stage. Two workers per stage give this three-stage pipeline six worker slots in total.

### Build the stages

1. `PipelineFactory.Create<TInput, TOutput>` takes the first `Func<TInput, Task<TOutput>>` and optional settings.
2. Each `AddStep` takes the previous output and returns a task with the next value. Steps may change the type.
3. `Build(items, finalAction)` takes `IEnumerable<TInput>` and a `Func<TCurrentOutput, Task>`. The final action consumes the last value. `JobSucceeded` reports that value after the action succeeds.

Use a repeatable source such as an array or list. If the count isn't available, the constructor enumerates the source to count it and the run enumerates it again. For a single-pass async source, use [Streaming](#streaming).

### Pipeline settings

Pass options to `Create`. Options passed again to `Build` replace the engine settings but do not resize the first transform's output buffer.

| Option | Effect |
| --- | --- |
| `MaxDegreeOfParallelism` | Default number of workers per stage. |
| `PerStageMaxDegreeOfParallelism` | Overrides the worker count for every built-in stage. |
| `StageBufferCapacity` | Capacity of the input and `AddStep` output buffers. Use a positive value. Defaults to twice the configured parallelism. The first transform's output always uses twice the parallelism supplied to `Create`. |
| `PreserveOriginalInput` | Defaults to `true`. If disabled, downstream events can contain `default(TInput)` instead of the original input. |
| `StageTimeout` | Time budget for one item at one stage, including retries. Falls back to `JobTimeout`. |
| `ContinueOnStageFailure` | By default, stage task faults propagate. Set to `true` to suppress them after all tasks finish. Producer faults still propagate. |
| `AllowGracefulStageShutdown` | With `true` (default), `Stop()` signals both producer and stages. With `false`, `Stop()` signals the producer but stages receive only the hard-abort token. |

### Pipeline failures and shutdown

- **Invalid input:** replace `"5"` with `"bad"`. The first stage reports a `FormatException` through `JobFailed`. The other two items can still finish without setting `ContinueOnStageFailure`.
- **Retries:** a retry repeats the failed stage, not the entire pipeline. Use `RetryPolicy.OnRetryAsync` for notifications. Keep `ItemPassedStage` handlers free of exceptions: they run after the downstream write but inside the retry scope. Throwing there can send a duplicate downstream. Make the final action safe to repeat as well.
- **Timeouts:** built-in delegates do not receive a cancellation token. A timer can cancel a pending channel write or retry delay but cannot interrupt your delegate. Apply deadlines to the underlying I/O.
- **Normal completion:** let the source finish and await `StartAsync()` to drain the pipeline. `Stop()` can leave items unprocessed, and `Abort()` signals both tokens.

### Stage events and metrics

- `ItemPassedStage` exposes `StageName` and `Item` (the original input when preserved), not the transformed value. `JobSucceeded` reports `ExecutionTime` for the terminal action, not end-to-end latency.
- `EnableStageMetrics` enables `GetStageMetrics("EntryTransformStage")` and `GetAllStageMetrics()`. Intermediate names start at `TransformStage_1`; the final stage is `ActionStage`. A missing or disabled stage returns `null` on individual lookup.
- `StageMetricsSnapshot` includes `ItemsProcessed`, `ItemsFailed`, `TotalItems`, `SuccessRate`, `AverageLatencyMs` and `QueueDepth`. Enable `MeasureJobExecutionTime` for latency measurements. For error reporting, rely on `JobFailed`: a stage can fail before its metrics collector is first used.

## ThreadManagedWorker

**Report progress from synchronous work.** `DoWork` runs on a background thread. An `async` handler would return before its work finishes.

```csharp
using System;
using SilverBullet.Parallelization;

using var worker = new ThreadManagedWorker();
worker.DoWork += (_, e) =>
{
    worker.WaitIfPaused();
    e.Result = Convert.ToInt32(e.Argument) * 2;
    worker.ReportProgress(100);
};
worker.ProgressChanged += (_, e) => Console.WriteLine($"{e.ProgressPercentage}%");
worker.RunWorkerCompleted += (_, e) =>
{
    if (e.Error is null && !e.Cancelled)
        Console.WriteLine($"Result: {e.Result}");
};
await worker.StartAsync(argument: 21);
```

Expect `100%` followed by `Result: 42`. Call `WaitIfPaused()` at safe points in longer loops. Check `Error` and `Cancelled` before reading `Result`. Unlike the five engines, this helper propagates cancellation as well as errors through `StartAsync()`.
