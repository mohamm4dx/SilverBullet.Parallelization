using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// A streaming parallelizer designed for unbounded workloads where items are processed as they arrive.
/// It uses a high-performance channel for asynchronous producer-consumer communication, making it ideal
/// for real-time data processing, message queues, and other stream-like sources.
/// </summary>
/// <typeparam name="TInput">The type of the input data for each job.</typeparam>
/// <typeparam name="TOutput">The type of the output data from each successful job.</typeparam>
public sealed class ChannelParallelizer<TInput, TOutput> : ParallelizerBase<TInput, TOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ChannelParallelizer{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="options">Configuration options for controlling the behavior of the parallel execution engine. If null, defaults are used.</param>
    /// <param name="capacity">
    /// The bounded capacity of the channel. A positive value creates a bounded channel, providing backpressure
    /// if consumers are slower than producers. A value of -1 creates an unbounded channel.
    /// </param>
    public ChannelParallelizer(ParallelizerOptions? options = null, int capacity = -1)
        : base(options)
    {
        // Initialize semaphore for CPU-bound concurrency control
        _cpuBoundSemaphore = new SemaphoreSlim(options?.MaxDegreeOfParallelism ?? Environment.ProcessorCount);

        BackpressurePolicy? backpressurePolicy = null;

        // Extract engine-specific options if provided
        if (options is ChannelParallelizerOptions channelOptions)
        {
            backpressurePolicy = channelOptions.Backpressure;
            if (capacity == -1)
                capacity = channelOptions.Capacity;
        }

        // Initialize backpressure manager if policy is configured
        if (backpressurePolicy != null)
        {
            _backpressureManager = new BackpressureManager(backpressurePolicy);

            // Use backpressure policy's queue size if capacity not explicitly set
            if (capacity == -1)
                capacity = backpressurePolicy.MaxQueueSize;
        }

        if (capacity > 0)
        {
            var boundedOptions = new BoundedChannelOptions(capacity)
            {
                SingleReader = false, // Allow multiple concurrent worker tasks.
                SingleWriter = false, // Allow multiple producers to add jobs.
                FullMode = BoundedChannelFullMode.Wait // Apply back-pressure when the channel is full.
            };

            _channel = Channel.CreateBounded<JobContainer<TInput, TOutput>>(boundedOptions);
        }
        else
        {
            var unboundedOptions = new UnboundedChannelOptions
            {
                SingleReader = false,
                SingleWriter = false
            };

            _channel = Channel.CreateUnbounded<JobContainer<TInput, TOutput>>(unboundedOptions);
        }
    }
    #endregion

    #region Fields
    private readonly Channel<JobContainer<TInput, TOutput>> _channel;
    private readonly BackpressureManager? _backpressureManager;
    private volatile int _successfulJobs;
    private volatile int _failedJobs;
    private const int FAST_PATH_BATCH_SIZE = 100; // Batch size for fast path pre-fetching to amortize Channel coordination overhead
    private readonly SemaphoreSlim _cpuBoundSemaphore; // For CPU-bound workload concurrency control
    #endregion

    #region Properties
    /// <summary>
    /// Gets the current number of pending items in the channel's queue.
    /// Returns 0 if the channel does not support counting.
    /// This property is highly useful for live monitoring and updating UI dashboards.
    /// </summary>
    public int CurrentQueueSize => _channel.Reader.CanCount ? _channel.Reader.Count : 0;

    /// <summary>
    /// Gets the backpressure manager if configured, otherwise null.
    /// Provides access to backpressure metrics such as dropped items, throttle count, and queue utilization.
    /// </summary>
    public BackpressureManager? BackpressureManager => _backpressureManager;
    #endregion

    #region Methods
    // --- Producer Methods ---

    /// <summary>
    /// Attempts to write a job to the channel synchronously.
    /// </summary>
    /// <param name="job">The job container to add.</param>
    /// <returns><c>true</c> if the job was written successfully; otherwise, <c>false</c> if the channel is full.</returns>
    public bool TryEnqueue(JobContainer<TInput, TOutput> job) => _channel.Writer.TryWrite(job);

    /// <inheritdoc/>
    public override void Enqueue(JobContainer<TInput, TOutput> job)
    {
        if (job is null)
            throw new ArgumentNullException(nameof(job));

        WriteBlocking(job);
        Metrics.AddTotalCount(1);
    }

    /// <inheritdoc/>
    public override async Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default)
    {
        if (job is null)
            throw new ArgumentNullException(nameof(job));

        // Apply backpressure management if configured
        if (_backpressureManager != null)
        {
            bool acquired = await _backpressureManager.TryAcquireSlotAsync(cancellationToken).ConfigureAwait(false);
            if (!acquired)
                return; // Job was dropped according to backpressure strategy
        }

        await _channel.Writer.WriteAsync(job, cancellationToken).ConfigureAwait(false);
        Metrics.AddTotalCount(1);
    }

    /// <summary>
    /// Synchronously enqueues a collection of jobs into the channel.
    /// If the channel is bounded and full, this method will block the current thread until space is available.
    /// </summary>
    /// <param name="jobs">The collection of jobs to be added.</param>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="jobs"/> collection is null.</exception>
    public override void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs)
    {
        if (jobs is null)
            throw new ArgumentNullException(nameof(jobs));

        long addedCount = 0;

        foreach (var job in jobs)
        {
            if (job is null)
                continue;

            WriteBlocking(job);
            addedCount++;
        }

        if (addedCount > 0)
            Metrics.AddTotalCount(addedCount);
    }

    /// <summary>
    /// Asynchronously enqueues a collection of jobs into the channel.
    /// If the channel is bounded and full, this method will asynchronously wait until space is available (Backpressure).
    /// </summary>
    /// <param name="jobs">The collection of jobs to be added.</param>
    /// <param name="cancellationToken">A token to cancel the enqueue operation.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="jobs"/> collection is null.</exception>
    public override async Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default)
    {
        if (jobs is null)
            throw new ArgumentNullException(nameof(jobs));

        long addedCount = 0;

        foreach (var job in jobs)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (job is null)
                continue;

            // Apply backpressure management if configured
            if (_backpressureManager != null)
            {
                bool acquired = await _backpressureManager.TryAcquireSlotAsync(cancellationToken).ConfigureAwait(false);
                if (!acquired)
                    continue; // Job was dropped according to backpressure strategy
            }

            await _channel.Writer.WriteAsync(job, cancellationToken).ConfigureAwait(false);
            addedCount++;
        }

        if (addedCount > 0)
            Metrics.AddTotalCount(addedCount);
    }

    /// <summary>
    /// Marks the underlying channel/queue as complete, indicating that no more jobs will be enqueued.
    /// This is used to initiate a GRACEFUL shutdown.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When you call <see cref="CompleteAdding"/>, the engine will NOT stop immediately.
    /// Instead, the workers will continue to process all remaining jobs in the queue.
    /// The engine will naturally complete and its Task will finish only after the queue is completely drained.
    /// </para>
    /// <para>
    /// Use this method when you have pushed all your data and want to ensure every single job is processed
    /// before the parallelizer shuts down. (Do not confuse this with <see cref="Stop"/>).
    /// </para>
    /// </remarks>
    public void CompleteAdding() => _channel.Writer.TryComplete();

    // --- Core Overrides ---

    /// <summary>
    /// Initiates the concurrent consumption of items from the channel.
    /// </summary>
    protected override async Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        // Check if fast path optimization is eligible
        if (OptimizationEligibility.CanUseOptimizedPath(Options))
        {
            await ExecuteFastPathAsync(hardToken).ConfigureAwait(false);
        }
        else
        {
            await ExecuteFullPathAsync(hardToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Fast path execution without retry/circuit breaker/timeout overhead.
    /// </summary>
    private async Task ExecuteFastPathAsync(CancellationToken hardToken)
    {
        var consumerTasks = new Task[State.MaxDegreeOfParallelism];

        for (var i = 0; i < State.MaxDegreeOfParallelism; i++)
            consumerTasks[i] = Task.Run(() => ConsumerLoopFastPathAsync(hardToken), hardToken);

        await Task.WhenAll(consumerTasks).ConfigureAwait(false);
    }

    /// <summary>
    /// Full path execution with all features enabled.
    /// </summary>
    private async Task ExecuteFullPathAsync(CancellationToken hardToken)
    {
        var consumerTasks = ListPool<Task>.Rent(State.MaxDegreeOfParallelism);
        try
        {
            for (var i = 0; i < State.MaxDegreeOfParallelism; i++)
                consumerTasks.Add(Task.Run(() => ConsumerLoopFullPathAsync(hardToken), hardToken));

            // The overall task completes when all consumers have finished.
            await Task.WhenAll(consumerTasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(consumerTasks);
        }
    }

    /// <summary>
    /// Overrides the default Stop behavior to gracefully complete the input channel.
    /// </summary>
    /// <param name="condition">An optional condition that must be met before applying the stop operation.</param>
    public override void Stop(ExecutionConditionBase? condition = null)
    {
        if (condition != null)
        {
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(_ => Stop(), TaskContinuationOptions.NotOnCanceled);

            return;
        }

        base.Stop();

        // Signal to consumers that no more work is coming.
        CompleteAdding();
    }

    /// <summary>
    /// Overrides the default Abort behavior to complete the channel with an error.
    /// </summary>
    /// <param name="condition">An optional condition that must be met before applying the abort operation.</param>
    public override void Abort(ExecutionConditionBase? condition = null)
    {
        if (condition != null)
        {
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(_ => Abort(), TaskContinuationOptions.NotOnCanceled);

            return;
        }

        base.Abort();
        _channel.Writer.TryComplete(new OperationCanceledException("Parallelizer was aborted."));
    }

    // --- Private Methods ---

    // Wrapped in Task.Run to prevent sync-over-async deadlocks when a bounded channel is full and blocks the thread.
    private void WriteBlocking(JobContainer<TInput, TOutput> job)
    {
        if (_channel.Writer.TryWrite(job))
            return;

        Task.Run(async () => await _channel.Writer.WriteAsync(job).ConfigureAwait(false))
            .GetAwaiter().GetResult();
    }

    /// <summary>
    /// Centralized method to process a single job, applying guards (Rate Limiting, Circuit Breaking, Pausing),
    /// RetryPolicy if configured, and ensures proper successful/failure counting and event emission.
    /// </summary>
    private async Task ProcessJobInternalAsync(JobContainer<TInput, TOutput> job, JobContext context, CancellationToken cancellationToken)
    {
        CancellationToken jobCancellationToken = cancellationToken;
        CancellationTokenSource? timeoutCts = null;
        TimeSpan? timeout = Options?.JobTimeout;

        // Apply per-job timeout.
        if (timeout.HasValue && timeout.Value > TimeSpan.Zero)
        {
            timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(timeout.Value);
            jobCancellationToken = timeoutCts.Token;

            // The user's workload must observe the timeout cancellation token.
            context = new JobContext(jobCancellationToken);
        }

        // Stopwatch.StartNew() keeps compatibility with .NET Standard 2.1.
        Stopwatch? sw = Options?.MeasureJobExecutionTime == true ? Stopwatch.StartNew() : null;

        try
        {
            TOutput result = await ExecuteWithRetryAsync(
                async _ => await job.Workload(job.Input, context).ConfigureAwait(false),
                jobCancellationToken,
                onRetrying: (ex, attempt) => OnJobRetrying(job.Input, ex, attempt)).ConfigureAwait(false);

            // Success evaluation is delegated to OnJobSucceeded -> ResultEvaluator strategy.
            TimeSpan executionTime = TimeSpan.Zero;

            if (sw != null)
            {
                sw.Stop();
                executionTime = sw.Elapsed;
            }

            OnJobSucceeded(job.Input, result, executionTime);
            var successCount = Interlocked.Increment(ref _successfulJobs);
            OnProgressChanged(
                successCount,
                _failedJobs,
                Metrics.TotalCount > 0 ? (int?)Metrics.TotalCount : null);
        }
        catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true && !cancellationToken.IsCancellationRequested)
        {
            TimeSpan executionTime = sw?.Elapsed ?? TimeSpan.Zero;
            var timeoutEx = new JobTimeoutException(timeout.GetValueOrDefault(), executionTime);

            CircuitBreaker?.RecordFailure();

            // The base OnJobFailed handles Metrics.IncrementError().
            OnJobFailed(job.Input, timeoutEx);
            var failCount = Interlocked.Increment(ref _failedJobs);
            OnProgressChanged(
                _successfulJobs,
                failCount,
                Metrics.TotalCount > 0 ? (int?)Metrics.TotalCount : null);
        }
        catch (OperationCanceledException)
        {
            // Global cancellation is handled by the consumer loop.
            throw;
        }
        catch (Exception ex)
        {
            OnJobFailed(job.Input, ex);
            var failCount = Interlocked.Increment(ref _failedJobs);
            OnProgressChanged(
                _successfulJobs,
                failCount,
                Metrics.TotalCount > 0 ? (int?)Metrics.TotalCount : null);
        }
        finally
        {
            timeoutCts?.Dispose();
        }
    }

    /// <summary>
    /// Fast path consumer loop with CPU-bound optimization.
    /// Uses direct Task.Run execution to minimize Channel coordination overhead for synchronous workloads.
    /// </summary>
    private async Task ConsumerLoopFastPathAsync(CancellationToken hardToken)
    {
        var batch = ArrayPool<JobContainer<TInput, TOutput>>.Shared.Rent(FAST_PATH_BATCH_SIZE);

        try
        {
            while (await _channel.Reader.WaitToReadAsync(hardToken).ConfigureAwait(false))
            {
                int batchCount = 0;

                // Collect batch from channel using non-async TryRead for minimal overhead
                while (batchCount < FAST_PATH_BATCH_SIZE && _channel.Reader.TryRead(out var job))
                {
                    batch[batchCount++] = job;
                }

                if (batchCount > 0)
                {
                    // CPU-bound optimization: Use Task.Run with semaphore for better thread pool scheduling
                    var batchTasks = new Task[batchCount];
                    for (int i = 0; i < batchCount; i++)
                    {
                        var job = batch[i]; // Capture for closure
                        batchTasks[i] = Task.Run(async () =>
                        {
                            await _cpuBoundSemaphore.WaitAsync(hardToken).ConfigureAwait(false);
                            try
                            {
                                var result = await job.Workload(job.Input, new JobContext(hardToken)).ConfigureAwait(false);
                                Interlocked.Increment(ref _successfulJobs);
                                Metrics.Tick();

                                // Fire success event (fast path skips execution time measurement)
                                OnJobSucceeded(job.Input, result, TimeSpan.Zero);
                            }
                            catch (Exception ex)
                            {
                                Interlocked.Increment(ref _failedJobs);
                                Metrics.Tick();

                                // Fire failed event
                                OnJobFailed(job.Input, ex);

                                // Re-throw to propagate to parent task
                                throw;
                            }
                            finally
                            {
                                _cpuBoundSemaphore.Release();
                                // Release backpressure slot after job processing
                                _backpressureManager?.ReleaseSlot();
                            }
                        }, hardToken);
                    }

                    // Wait for all tasks in the batch to complete
                    // Note: Exceptions will be aggregated in AggregateException
                    try
                    {
                        await Task.WhenAll(batchTasks).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Exceptions already logged via OnJobFailed, continue processing
                    }

                    Metrics.AddTotalCount(batchCount);
                }
            }
        }
        finally
        {
            ArrayPool<JobContainer<TInput, TOutput>>.Shared.Return(batch);
        }
    }

    /// <summary>
    /// Full path consumer loop with all features enabled.
    /// </summary>
    private async Task ConsumerLoopFullPathAsync(CancellationToken hardToken)
    {
        // The loop exits gracefully when the channel is completed and empty.
        await foreach (var job in _channel.Reader.ReadAllAsync(hardToken).ConfigureAwait(false))
        {
            if (ShouldSkip())
            {
                // Tick to keep progress counts accurate for skipped items.
                Metrics.Tick();

                // Release backpressure slot if applicable
                _backpressureManager?.ReleaseSlot();

                continue;
            }

            // Context is created per job to guarantee complete isolation.
            var context = new JobContext(hardToken);

            try
            {
                // Pause, rate limiting and circuit breaking are handled inside ExecuteWithRetryAsync via the base class.
                await ProcessJobInternalAsync(job, context, hardToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected during hard abort.
                break;
            }
            catch
            {
                /* Managed inside ProcessJobInternalAsync */
            }
            finally
            {
                Metrics.Tick();

                // Release backpressure slot after job processing
                _backpressureManager?.ReleaseSlot();
            }
        }
    }

    /// <summary>
    /// Releases resources used by the ChannelParallelizer.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _backpressureManager?.Dispose();
            _cpuBoundSemaphore?.Dispose();
        }

        base.Dispose(disposing);
    }
    #endregion
}