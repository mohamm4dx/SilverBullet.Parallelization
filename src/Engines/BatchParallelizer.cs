using System.Collections.Concurrent;
using System.Diagnostics;

namespace SilverBullet.Parallelization;

/// <summary>
/// A unified batch processor that operates on a finite, pre-populated queued workload.
/// Supports multiple execution modes including dynamic Adaptive Scaling based on CPU usage.
/// </summary>
/// <typeparam name="TInput">The type of the input data for each job.</typeparam>
/// <typeparam name="TOutput">The type of the output data from each successful job.</typeparam>
public sealed class BatchParallelizer<TInput, TOutput> : ParallelizerBase<TInput, TOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="BatchParallelizer{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="options">Configuration options for the parallelizer.</param>
    public BatchParallelizer(ParallelizerOptions? options = null) : base(options)
    {
        _targetDegreeOfParallelism = State.MaxDegreeOfParallelism;
        MinDegreeOfParallelism = Math.Max(1, State.MaxDegreeOfParallelism / 2);

        // Extract engine-specific options if provided
        if (options is BatchParallelizerOptions batchOptions)
        {
            ExecutionMode = batchOptions.ExecutionMode;
            MinDegreeOfParallelism = batchOptions.MinDegreeOfParallelism;
            _adaptiveConcurrencyPolicy = batchOptions.AdaptiveConcurrency;
        }
    }
    #endregion

    #region Fields
    private readonly ConcurrentQueue<JobContainer<TInput, TOutput>> _workloadQueue = new();
    private int _activeWorkers;
    private int _targetDegreeOfParallelism;
    private ThroughputMonitor? _throughputMonitor;
    private AdaptiveConcurrencyController? _adaptiveController;
    private AdaptiveConcurrencyPolicy? _adaptiveConcurrencyPolicy;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the number of jobs currently waiting in the queue.
    /// </summary>
    public int PendingJobsCount => _workloadQueue.Count;

    /// <summary>
    /// Gets or sets the execution strategy for the batch.
    /// Determines the underlying concurrency mechanism used to process the jobs.
    /// </summary>
    public BatchExecutionMode ExecutionMode { get; set; } = BatchExecutionMode.WorkerPool;

    /// <summary>
    /// Gets or sets the minimum degree of parallelism for adaptive scaling.
    /// Only applicable when <see cref="ExecutionMode"/> is <see cref="BatchExecutionMode.CpuAdaptive"/>.
    /// </summary>
    public int MinDegreeOfParallelism { get; set; }
    #endregion

    #region Methods
    // --- Core Overrides ---

    /// <inheritdoc />
    public override void Enqueue(JobContainer<TInput, TOutput> job)
    {
        EnsureCanEnqueue();

        if (job is null)
            throw new ArgumentNullException(nameof(job));

        _workloadQueue.Enqueue(job);
        Metrics.AddTotalCount(1);
    }

    /// <inheritdoc />
    public override Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default)
    {
        Enqueue(job);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public override void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs)
    {
        EnsureCanEnqueue();

        if (jobs is null)
            throw new ArgumentNullException(nameof(jobs));

        long addedCount = 0;

        foreach (var job in jobs)
        {
            if (job is null)
                continue;

            _workloadQueue.Enqueue(job);
            addedCount++;
        }

        if (addedCount > 0)
            Metrics.AddTotalCount(addedCount);
    }

    /// <inheritdoc />
    public override Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default)
    {
        EnsureCanEnqueue();

        if (jobs is null)
            throw new ArgumentNullException(nameof(jobs));

        long addedCount = 0;

        foreach (var job in jobs)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (job is null)
                continue;

            _workloadQueue.Enqueue(job);
            addedCount++;
        }

        if (addedCount > 0)
            Metrics.AddTotalCount(addedCount);

        return Task.CompletedTask;
    }

    /// <summary>
    /// Initiates the execution of the batch based on the selected <see cref="ExecutionMode"/>.
    /// </summary>
    protected override async Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        while (!hardToken.IsCancellationRequested && ShouldSkip())
        {
            if (!_workloadQueue.TryDequeue(out _))
                break;
        }

        // Fast path routing: when no retry/circuit breaker/timeout/rate limit is configured,
        // use optimized fast path for WorkerPool mode
        bool useFastPath = ExecutionMode == BatchExecutionMode.WorkerPool
                        && OptimizationEligibility.CanUseOptimizedPath(Options);

        switch (ExecutionMode)
        {
            case BatchExecutionMode.CpuAdaptive:
                await RunAdaptiveAsync(hardToken, softToken).ConfigureAwait(false);
                break;
            case BatchExecutionMode.ThroughputAdaptive:
                await RunThroughputAdaptiveAsync(hardToken, softToken).ConfigureAwait(false);
                break;
            case BatchExecutionMode.UnboundedTasks:
                await RunUnboundedAsync(hardToken, softToken).ConfigureAwait(false);
                break;
            case BatchExecutionMode.DedicatedThreads:
                await RunDedicatedThreadsAsync(hardToken, softToken).ConfigureAwait(false);
                break;
            case BatchExecutionMode.WorkerPool:
            default:
                if (useFastPath)
                    await RunWorkerPoolFastPathAsync(hardToken, softToken).ConfigureAwait(false);
                else
                    await RunWorkerPoolAsync(hardToken, softToken).ConfigureAwait(false);
                break;
        }
    }

    // --- Helpers ---

    // Jobs added after start would let the engine complete prematurely, so adding is limited to Idle/Scheduled.
    private void EnsureCanEnqueue()
    {
        if (State.Status != ParallelizerStatus.Idle && State.Status != ParallelizerStatus.Scheduled)
        {
            throw new InvalidOperationException(
                "BatchParallelizer inherently requires all jobs to be added BEFORE " +
                "the engine is started. Please add jobs while the status is Idle.");
        }
    }

    // Applies the job timeout, retry policy, guards, and success/failure reporting for a single job.
    private async Task ProcessJobInternalAsync(JobContainer<TInput, TOutput> job, JobContext context, CancellationToken cancellationToken)
    {
        // Check pause state before processing
        await WaitIfPausedAsync(cancellationToken).ConfigureAwait(false);

        CancellationToken jobCancellationToken = cancellationToken;
        CancellationTokenSource? timeoutCts = null;
        TimeSpan? timeout = Options?.JobTimeout;
        bool measureTime = Options?.MeasureJobExecutionTime == true;

#if DEBUG
        Console.WriteLine($"[ProcessJob] START: Options type={Options?.GetType().Name}, timeout={timeout?.TotalMilliseconds}ms");
#endif
        if (timeout.HasValue && timeout.Value > TimeSpan.Zero)
        {
            timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(timeout.Value);
            jobCancellationToken = timeoutCts.Token;
            context = new JobContext(jobCancellationToken);
#if DEBUG
            Console.WriteLine($"[ProcessJob] Timeout CTS created: {timeout.Value.TotalMilliseconds}ms, jobCancellationToken.CanBeCanceled={jobCancellationToken.CanBeCanceled}");
#endif
        }
        else
        {
#if DEBUG
            Console.WriteLine($"[ProcessJob] No timeout (timeout={timeout})");
#endif
        }

        long startTimestamp = measureTime ? Stopwatch.GetTimestamp() : 0;

        try
        {
            TOutput result = await ExecuteWithRetryAsync(
                async _ => await job.Workload(job.Input, context).ConfigureAwait(false),
                jobCancellationToken,
                onRetrying: (ex, attempt) => OnJobRetrying(job.Input, ex, attempt)).ConfigureAwait(false);

            TimeSpan executionTime = measureTime ? StopwatchUtils.GetElapsedTime(startTimestamp) : TimeSpan.Zero;
#if DEBUG
            Console.WriteLine($"[ProcessJob] Job succeeded, executionTime={executionTime.TotalMilliseconds}ms");
#endif

            OnJobSucceeded(job.Input, result, executionTime);
        }
        catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true)
        {
            TimeSpan executionTime = measureTime ? StopwatchUtils.GetElapsedTime(startTimestamp) : TimeSpan.Zero;
#if DEBUG
            Console.WriteLine($"[ProcessJob] TIMEOUT CAUGHT: timeoutCts.IsCancellationRequested={timeoutCts?.IsCancellationRequested}, globalCancelled={cancellationToken.IsCancellationRequested}");
#endif
            var timeoutEx = new JobTimeoutException(timeout.GetValueOrDefault(), executionTime);

            CircuitBreaker?.RecordFailure();
            OnJobFailed(job.Input, timeoutEx);
        }
        catch (OperationCanceledException)
        {
#if DEBUG
            Console.WriteLine($"[ProcessJob] Global cancellation or other cancel: timeoutCts.IsCancellationRequested={timeoutCts?.IsCancellationRequested}, globalCancelled={cancellationToken.IsCancellationRequested}");
#endif
            // Canceled globally; let the caller stop.
            throw;
        }
        catch (Exception ex)
        {
#if DEBUG
            Console.WriteLine($"[ProcessJob] Exception caught: {ex.GetType().Name} - {ex.Message}");
#endif
            OnJobFailed(job.Input, ex);
        }
        finally
        {
            timeoutCts?.Dispose();
        }
    }

    // --- Worker Pool Strategy ---

    private async Task RunWorkerPoolAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var workerTasks = ListPool<Task>.Rent(State.MaxDegreeOfParallelism);
        try
        {
            for (var i = 0; i < State.MaxDegreeOfParallelism; i++)
                workerTasks.Add(Task.Run(() => WorkerLoopAsync(hardToken, softToken), hardToken));

            await Task.WhenAll(workerTasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(workerTasks);
        }
    }

    // --- Worker Pool Fast Path (No Retry/CircuitBreaker/Timeout) ---

    private async Task RunWorkerPoolFastPathAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var workerTasks = new Task[State.MaxDegreeOfParallelism];

        for (var i = 0; i < State.MaxDegreeOfParallelism; i++)
            workerTasks[i] = Task.Run(() => WorkerLoopFastPathAsync(hardToken, softToken), hardToken);

        await Task.WhenAll(workerTasks).ConfigureAwait(false);
    }

    private async Task WorkerLoopFastPathAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested && _workloadQueue.TryDequeue(out var job))
        {
            if (hardToken.IsCancellationRequested)
                break;

            var context = new JobContext(hardToken);

            try
            {
                await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch { /* Continue processing remaining jobs */ }
            finally { Metrics.Tick(); }
        }
    }


    private async Task WorkerLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested && _workloadQueue.TryDequeue(out var job))
        {
            if (hardToken.IsCancellationRequested)
                break;

            // Fresh context per job to prevent metadata pollution.
            var context = new JobContext(hardToken);

            try
            {
                await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch { /* Managed inside ProcessJobInternalAsync */ }
            finally { Metrics.Tick(); }
        }
    }

    // --- Unbounded Strategy ---

    private async Task RunUnboundedAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var tasks = ListPool<Task>.Rent();

        // High-capacity throttle prevents memory exhaustion and ThreadPool starvation on huge queues.
        const int maxUnboundedCapacity = 10000;

        using var throttle = new SemaphoreSlim(maxUnboundedCapacity);

        // Token checks precede the dequeue so a stopped run never drops a job from the queue.
        while (!softToken.IsCancellationRequested && !hardToken.IsCancellationRequested && _workloadQueue.TryDequeue(out var job))
        {
            await throttle.WaitAsync(hardToken).ConfigureAwait(false);

            tasks.Add(Task.Run(async () =>
            {
                try
                {
                    if (hardToken.IsCancellationRequested)
                        return;

                    var context = new JobContext(hardToken);

                    try
                    {
                        await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) { return; }
                    catch { /* Managed inside ProcessJobInternalAsync */ }
                    finally { Metrics.Tick(); }
                }
                finally
                {
                    throttle.Release();
                }
            }, hardToken));
        }

        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(tasks);
        }
    }

    // --- Dedicated Threads Strategy ---

    private Task RunDedicatedThreadsAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var workers = new List<Thread>(State.MaxDegreeOfParallelism);

        for (var i = 0; i < State.MaxDegreeOfParallelism; i++)
        {
            var thread = new Thread(() =>
            {
                while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested && _workloadQueue.TryDequeue(out var job))
                {
                    if (hardToken.IsCancellationRequested)
                        break;

                    var context = new JobContext(hardToken);

                    try
                    {
                        // Blocking is acceptable on a dedicated OS thread; it does not occupy the ThreadPool.
                        ProcessJobInternalAsync(job, context, hardToken).GetAwaiter().GetResult();
                    }
                    catch (OperationCanceledException) { break; }
                    catch { /* Managed inside ProcessJobInternalAsync */ }
                    finally { Metrics.Tick(); }
                }
            })
            {
                IsBackground = true,
                Name = $"BatchWorker-Thread-{i + 1}"
            };

            workers.Add(thread);
            thread.Start();
        }

        // No token: the returned task must not complete before every worker thread has exited.
        return Task.Run(() =>
        {
            foreach (var thread in workers)
                thread.Join();
        });
    }

    // --- Adaptive Strategy ---

    private async Task RunAdaptiveAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        _ = Task.Run(() => ResourceMonitorLoopAsync(hardToken, softToken), hardToken);

        AdjustAdaptiveWorkers(hardToken, softToken);

        try
        {
            // After a soft stop the queue is intentionally left non-empty; only running workers are awaited.
            while (((!_workloadQueue.IsEmpty && !softToken.IsCancellationRequested) || Volatile.Read(ref _activeWorkers) > 0)
                   && !hardToken.IsCancellationRequested)
            {
                await Task.Delay(100, hardToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Expected when the hard token is canceled during the delay.
        }
    }

    private void AdjustAdaptiveWorkers(CancellationToken hardToken, CancellationToken softToken)
    {
        while (!_workloadQueue.IsEmpty && !hardToken.IsCancellationRequested)
        {
            int currentActive = Volatile.Read(ref _activeWorkers);
            int target = Volatile.Read(ref _targetDegreeOfParallelism);

            if (currentActive >= target)
                break;

            // Compare-exchange prevents spawning too many workers under races.
            if (Interlocked.CompareExchange(ref _activeWorkers, currentActive + 1, currentActive) == currentActive)
                _ = Task.Run(() => AdaptiveWorkerLoopAsync(hardToken, softToken), hardToken);
        }
    }

    private async Task AdaptiveWorkerLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        try
        {
            while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested)
            {
                if (Volatile.Read(ref _activeWorkers) > Volatile.Read(ref _targetDegreeOfParallelism))
                    break;

                if (!_workloadQueue.TryDequeue(out var job))
                    break;

                var context = new JobContext(hardToken);

                try
                {
                    await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }
                catch { /* Managed inside ProcessJobInternalAsync */ }
                finally { Metrics.Tick(); }
            }
        }
        finally
        {
            Interlocked.Decrement(ref _activeWorkers);
        }
    }

    private async Task ResourceMonitorLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        using var process = Process.GetCurrentProcess();

        var lastCpuTime = process.TotalProcessorTime;
        var lastCheckTime = DateTime.UtcNow;

        try
        {
            while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested && State.Status == ParallelizerStatus.Running)
            {
                await Task.Delay(500, hardToken).ConfigureAwait(false);

                var cpuTime = process.TotalProcessorTime;
                var now = DateTime.UtcNow;
                var cpuUsedMs = (cpuTime - lastCpuTime).TotalMilliseconds;
                var totalMsPassed = (now - lastCheckTime).TotalMilliseconds;

                if (totalMsPassed <= 0)
                    continue;

                lastCpuTime = cpuTime;
                lastCheckTime = now;

                var cpuUsagePercent = cpuUsedMs / (Environment.ProcessorCount * totalMsPassed) * 100;
                int target = Volatile.Read(ref _targetDegreeOfParallelism);

                if (cpuUsagePercent > 85.0)
                    Interlocked.Exchange(ref _targetDegreeOfParallelism, Math.Max(MinDegreeOfParallelism, target - 2));
                else if (cpuUsagePercent < 60.0)
                    Interlocked.Exchange(ref _targetDegreeOfParallelism, Math.Min(State.MaxDegreeOfParallelism, target + 2));

                AdjustAdaptiveWorkers(hardToken, softToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful exit on cancellation during the delay.
        }
    }

    // --- Throughput Adaptive Strategy ---

    private async Task RunThroughputAdaptiveAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        if (_adaptiveConcurrencyPolicy == null)
            throw new InvalidOperationException("ThroughputAdaptive mode requires AdaptiveConcurrencyPolicy to be set in options.");

        _throughputMonitor = new ThroughputMonitor(_adaptiveConcurrencyPolicy.SamplingWindowSize);
        _adaptiveController = new AdaptiveConcurrencyController(_adaptiveConcurrencyPolicy, _throughputMonitor);

        // Set initial DOP
        State.DegreeOfParallelism = Volatile.Read(ref _targetDegreeOfParallelism);

        // Start monitoring loop
        _ = Task.Run(() => ThroughputMonitorLoopAsync(hardToken, softToken), hardToken);

        AdjustThroughputAdaptiveWorkers(hardToken, softToken);

        try
        {
            // Wait until queue is empty and all workers finished
            while (((!_workloadQueue.IsEmpty && !softToken.IsCancellationRequested) || Volatile.Read(ref _activeWorkers) > 0)
                   && !hardToken.IsCancellationRequested)
            {
                await Task.Delay(100, hardToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Expected when the hard token is canceled during the delay.
        }
    }

    private void AdjustThroughputAdaptiveWorkers(CancellationToken hardToken, CancellationToken softToken)
    {
        while (!_workloadQueue.IsEmpty && !hardToken.IsCancellationRequested)
        {
            int currentActive = Volatile.Read(ref _activeWorkers);
            int target = Volatile.Read(ref _targetDegreeOfParallelism);

            if (currentActive >= target)
                break;

            // Compare-exchange prevents spawning too many workers under races.
            if (Interlocked.CompareExchange(ref _activeWorkers, currentActive + 1, currentActive) == currentActive)
                _ = Task.Run(() => ThroughputAdaptiveWorkerLoopAsync(hardToken, softToken), hardToken);
        }
    }

    private async Task ThroughputAdaptiveWorkerLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        try
        {
            while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested)
            {
                if (Volatile.Read(ref _activeWorkers) > Volatile.Read(ref _targetDegreeOfParallelism))
                    break;

                if (!_workloadQueue.TryDequeue(out var job))
                    break;

                var context = new JobContext(hardToken);
                var sw = Stopwatch.StartNew();

                try
                {
                    await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }
                catch { /* Managed inside ProcessJobInternalAsync */ }
                finally
                {
                    sw.Stop();
                    _throughputMonitor?.RecordSample(sw.Elapsed);
                    Metrics.Tick();
                }
            }
        }
        finally
        {
            Interlocked.Decrement(ref _activeWorkers);
        }
    }

    private async Task ThroughputMonitorLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        try
        {
            while (!hardToken.IsCancellationRequested && !softToken.IsCancellationRequested && State.Status == ParallelizerStatus.Running)
            {
                await Task.Delay(_adaptiveConcurrencyPolicy?.AdaptationInterval ?? TimeSpan.FromSeconds(1), hardToken).ConfigureAwait(false);

                if (_adaptiveController == null || _throughputMonitor == null)
                    break;

                var snapshot = _throughputMonitor.GetSnapshot();
                int optimalDegree = _adaptiveController.Adapt();

                Interlocked.Exchange(ref _targetDegreeOfParallelism, optimalDegree);
                State.DegreeOfParallelism = optimalDegree;

                AdjustThroughputAdaptiveWorkers(hardToken, softToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful exit on cancellation during the delay.
        }
    }
    #endregion
}