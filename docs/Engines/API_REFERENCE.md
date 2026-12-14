# API reference

[Getting started](../../README.md#first-batch) · [Engine examples](ENGINES_GUIDE.md) · [Pipeline settings](ENGINES_GUIDE.md#pipeline-settings) · [Object pools](../Performance/OBJECTPOOL.md)

Import `SilverBullet.Parallelization`. All five engines inherit `ParallelizerBase<TInput, TOutput>`. `ThreadManagedWorker` is a separate helper for one synchronous operation.

## Create an engine

Use `ParallelizerFactory` for the following methods. Each accepts an optional, engine-specific options object as its last argument.

| Factory method | Options | Input |
| --- | --- | --- |
| `CreateBatch<TInput, TOutput>` | `BatchParallelizerOptions` | Jobs queued before the run |
| `CreateChannel<TInput, TOutput>` | `ChannelParallelizerOptions` | Jobs written by producers |
| `CreatePriority<TInput, TOutput>` | `PriorityParallelizerOptions` | Jobs with optional integer priorities |
| `CreateStreaming<TInput, TOutput>` | `StreamingParallelizerOptions` | `IAsyncEnumerable<TInput>` and `Func<TInput, CancellationToken, Task<TOutput>>` |
| `CreatePipeline<TInput, TOutput>` | `PipelineParallelizerOptions` | `IEnumerable<TInput>` and a function that builds a list of `IPipelineStage` instances from a channel reader and pipeline context |

For a typed pipeline, prefer **`PipelineFactory.Create`** followed by `AddStep` and `Build`. For a synchronous source and one shared operation, use the `StreamingParallelizer<TInput, TOutput>` constructor that takes `IEnumerable<TInput>`.

## Submit jobs

`JobContainer<TInput, TOutput>.Create(input, workload, customTitle)` takes a `Func<TInput, JobContext, ValueTask<TOutput>>`. The optional title defaults to `Job-{input}`. Pass `context.CancellationToken` to cancellable calls.

Use `SetMetadata`, `GetMetadata<T>`, `ContainsMetadata`, `TryRemoveMetadata` and `ClearMetadata` to share state across [attempts of one job](ENGINES_GUIDE.md#batch). Keys are case-insensitive. `GetMetadata<T>` returns `default(T)` if the key is missing or the type differs. `context.Pause()`, `WaitIfPausedAsync()` and `Resume()` control a separate, job-local pause, not the engine's pause.

- **Batch and Priority:** use `Enqueue`, `EnqueueRange` or their `Async` variants while `State.Status` is `Idle` or `Scheduled`. Check `PendingJobsCount` for jobs still queued. The async methods submit work; they do not wait for it to finish.
- **Channel:** use `EnqueueAsync` or `EnqueueRangeAsync` to wait for space without blocking a thread. `TryEnqueue` attempts an immediate write. Synchronous `Enqueue` and `EnqueueRange` can block. Call `CompleteAdding()` after all producers finish, then await the run task.
- **Streaming and Pipeline:** pass the source at construction. The enqueue methods throw `NotSupportedException`.

## Lifecycle

Prefer `await engine.StartAsync()` over `Start()`, which does not return the run task. Keep the task if you need to control an active run. Use a fresh engine for each run and dispose it after completion.

| Member | Behavior |
| --- | --- |
| `State.Status` | `Completed` can include failed jobs. If an `OperationCanceledException` reaches the engine's `StartAsync()`, it sets `Canceled` without rethrowing. Other unhandled exceptions set `Faulted` and propagate. |
| `Pause()` / `Resume()` | Request a pause or resume at engine checkpoints. Already running delegates are not suspended. |
| `Stop()` | Request a soft stop. For Channel, use `CompleteAdding()` for normal end-of-input. |
| `Abort()` | Request cancellation through the hard and soft tokens. Work that ignores cancellation may continue. |
| `StopAsync()` / `AbortAsync()` | Request the operation and wait for a terminal state. Use on an active run, not an idle engine. |
| `WaitCompletionAsync(token)` | Wait for a terminal status. Canceling this wait does not abort the run. Await the original task to observe engine exceptions. |
| `ChangeDegreeOfParallelism(newValue)` / `ChangeDegreeOfParallelismAsync(newValue)` | Accept values from 1 to `State.MaxDegreeOfParallelism`. They change engine state but do not rebuild fixed worker arrays. Set the intended limit before starting. |

`Start`, `Pause`, `Resume`, `Stop`, `Abort` and their async versions accept an optional `ExecutionConditionBase`. For example, `await engine.StartAsync(new RelativeTimeCondition(TimeSpan.FromSeconds(5)))` delays the start. Other choices include `AbsoluteTimeCondition` (UTC), `FileExistsCondition`, `PredicateCondition` and `CompositeExecutionCondition` (wait for all). `MessageOnlyCondition` does not delay execution. `State.PendingCondition` and `State.WaitMessage` describe a pending condition. `SkipWait()` interrupts the current condition or retry delay, not the job itself.

## Common options

Use the matching options class, not `new ParallelizerOptions()`; the base class is abstract. Set options before creating the engine.

| Option | Meaning |
| --- | --- |
| `MaxDegreeOfParallelism` | Positive worker count, default `Environment.ProcessorCount`. Pipeline applies it per stage. Batch has modes with different limits. |
| `Skip` | Nonnegative number of initial items to skip in Batch, Channel, Streaming and Pipeline. Priority does not implement skipping. |
| `MeasureJobExecutionTime` | Enable timing for `JobResult.ExecutionTime`; otherwise expect zero. |
| `JobTimeout` | Positive, optional time budget. Cancellation is cooperative. See the engine differences below. |
| `RetryPolicy` | No retries by default. `new RetryPolicy(2)` allows two retries after the initial attempt, with exponential backoff and jitter. `ShouldRetry` filters exceptions, `Delay` calculates the wait and `OnRetryAsync` runs before the delay. Cancellation is not retried. |
| `RateLimit` | `new RateLimitPolicy(10, TimeSpan.FromSeconds(1))` makes each attempt hold one of ten permits for one second. This is separate from the worker count. |
| `CircuitBreaker` | `new CircuitBreakerPolicy(5, TimeSpan.FromSeconds(30))` opens after five consecutive recorded failures. The default action is `ThrowException` (`CircuitBreakerOpenException`); `PauseExecution` waits for the reset interval. |

### Timeouts and pauses

Channel and Streaming can use an optimized path when retries, circuit breaking, rate limiting, timing and event batching are off and `Skip` is zero. Streaming also requires backpressure to be off. `MeasureJobExecutionTime = true` selects the full path in either engine.

- **Batch and Priority:** the job token covers processing and retries. Pass it to your I/O. A timeout can surface through `JobFailed` as `JobTimeoutException`.
- **Channel:** the full path handles timeouts like Batch. The optimized path skips timeout and pause checks, even if `JobTimeout` is set.
- **Streaming:** the optimized path also skips pause checks. The engine passes the run token, not a per-item timeout token. Implement timeouts in the work function, for example with a linked cancellation source and `CancelAfter`.
- **Pipeline:** see [stage timeouts and shutdown](ENGINES_GUIDE.md#pipeline-failures-and-shutdown). The built-in delegates do not take a token.

## Batch options

Set `BatchParallelizerOptions.ExecutionMode` to a `BatchExecutionMode` value:

| Mode | Behavior |
| --- | --- |
| `WorkerPool` | Default. Starts a fixed number of workers. |
| `DedicatedThreads` | Starts dedicated threads that wait for each job to finish. |
| `UnboundedTasks` | Schedules a task per job with an internal throttle of 10,000, not the configured worker limit. |
| `CpuAdaptive` | Adjusts workers based on CPU usage. Configure `MinDegreeOfParallelism` and `MaxDegreeOfParallelism`. |
| `ThroughputAdaptive` | Requires `AdaptiveConcurrency`, for example `new AdaptiveConcurrencyPolicy(1, 8)`. Configure sampling, adjustment steps and throughput or latency targets on that policy. |

## Channel and Streaming buffers

`ChannelParallelizerOptions.Capacity` defaults to `-1` (unbounded without a policy). A positive value bounds the channel. `CurrentQueueSize` counts queued jobs when the channel reader supports counting. Streaming uses an unbounded buffer on its optimized path; configure backpressure for a fast source and slow consumers.

Both options classes accept `Backpressure = new BackpressurePolicy(100)`. The default `Block` strategy waits for a slot. A slot stays occupied until processing finishes, so the limit includes running jobs as well as waiting ones. For Channel, use only async writes with this policy: synchronous writes and `TryEnqueue` bypass slot acquisition. If `Capacity` is `-1`, the policy's `MaxQueueSize` also sets the initial channel capacity.

- `DropNewest` skips an incoming item when full. An async write can complete without accepting the item. Check `BackpressureManager.DroppedItemsCount`.
- `ThrowException` raises `RateLimitExceededException` at capacity.
- `DropOldest` adjusts slot accounting but does not remove the oldest item from the underlying channel. Do not rely on it for eviction.

`BackpressureManager.AdaptQueueSize()` can change the policy's reported maximum when adaptive sizing is enabled. It does not resize the existing channel or semaphore.

## Priority options

`PriorityParallelizerOptions.Priority` defaults to the engine's balanced policy when omitted. Use `PriorityPolicy.CreateStrict()`, `CreateBalanced()` or `CreateFair()`. The policy clamps priorities to `MinPriority` and `MaxPriority`; jobs without a priority use `DefaultPriority`.

`Enqueue(job, priority)` and `EnqueueRange(jobs, priority)` assign explicit priorities. Use `TryGetPriority(job, out priority)` and `UpdatePriority(job, newPriority)` on pending jobs. Higher numbers are selected first. Starvation prevention and fair scheduling can raise the priority of waiting jobs.

## Results and errors

Handlers can run concurrently. Keep them short, avoid throwing and synchronize access to shared state. See [First batch](../../README.md#first-batch) for individual results and errors.

| Event | Payload |
| --- | --- |
| `JobSucceeded` | `JobResult<TInput, TOutput>`: `Input`, `Output`, `ExecutionTime` |
| `JobFailed` | `JobError<TInput>`: `Input`, `Exception`, optional `ErrorMessage`. Use `Exception.Message` for the underlying error. |
| `JobRetrying` | `RetryEventArgs<TInput>`: `Input`, `Exception`, one-based `RetryIndex`. For Pipeline use `RetryPolicy.OnRetryAsync` instead. |
| `ProgressChanged` | `JobProgressEventArgs`: `SuccessfulJobs`, `FailedJobs`, `TotalProcessed`, nullable `ExpectedTotalJobs` and `Percentage`. Channel's full path reports counts. Streaming's full path reports zeros with no expected total. Do not rely on this event for other paths. |
| `ExecutionCompleted` | Final `ParallelizerStatus`. Engine-level faults can also propagate through `StartAsync`. |

### Batch event delivery

`EventBatching` replaces individual result, error and progress events with `JobSucceededBatch` (`Results`), `JobFailedBatch` (`Errors`) and `ProgressChangedBatch` (`ProgressUpdates`, `Latest`). It does not change the execution mode. Each event type has its own buffer. Defaults are 100 items, 50 ms and `FlushOnDispose = true`.

This example sets the batch size to two for three jobs. A partial batch can still be buffered when `StartAsync()` returns. Leaving the `using` block flushes pending results before the final count is printed.

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

var options = new BatchParallelizerOptions
{
    EventBatching = new EventBatchingOptions(2, TimeSpan.FromSeconds(5))
};

int received = 0;
using (var engine = ParallelizerFactory.CreateBatch<int, int>(options))
{
    engine.JobSucceededBatch += (_, batch) => Interlocked.Add(ref received, batch.Results.Count);
    engine.JobFailedBatch += (_, batch) =>
    {
        foreach (var error in batch.Errors)
            Console.Error.WriteLine(error.Exception.Message);
    };

    foreach (int n in new[] { 1, 2, 3 })
        engine.Enqueue(JobContainer<int, int>.Create(n, (x, _) => new ValueTask<int>(x * x)));

    await engine.StartAsync();
}
Console.WriteLine($"Received {received} results"); // Received 3 results
```

## Metrics

See [the runnable metrics example](../Monitoring/METRICS.md) for result classification, optional providers and observers, or [application examples](../Integration/APPLICATIONS.md) for UI updates and HTTP responses.

- `Metrics` is an `ExecutionMetrics` instance. `Progress` is a fraction, not a percentage, and is zero without a positive `TotalCount`. `SkippedCount` reflects the configured skip. `RetriedCount` can include failures rejected by the retry filter or limit.
- Use result and error events for exact application counts. Streaming does not maintain processed totals. Channel's optimized path can count writes again on consumption, and `TryEnqueue` does not increment `TotalCount` on write.
- `Metrics.Elapsed`, `CPM`, `ETA` and `Remaining` describe the run. Use `Metrics.Subscribe(observer)` and `Unsubscribe(observer)` with `IMetricsObserver`, or listen to `PropertyChanged`. `MetricsProgress` reports at run completion; `JobProgress` receives progress reports where the engine emits them.
- `engine.Metrics.Custom["Saved"].Increment()` updates a named counter. Read `.Value` after the run. Custom counters reset at the start. `Options.ResultEvaluator` accepts an `IResultEvaluator` to classify non-null successful outputs.
- `OptionalMetrics.RegisterMetric(name, valueProvider, category)` registers a value provider. Use `TryGetValue<T>`, `GetMetricNames` and `UnregisterMetric` to inspect or remove it. Pipeline also supports [stage metrics](ENGINES_GUIDE.md#stage-events-and-metrics).
