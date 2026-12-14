namespace SilverBullet.Parallelization;

/// <summary>
/// The foundational base class providing core parallelization mechanics, including
/// engine state management, metrics tracking, event publishing, scheduling, concurrency scaling, and lifecycle control.
/// </summary>
/// <typeparam name="TInput">The type of the input data items to be processed by the engine.</typeparam>
/// <typeparam name="TOutput">The type of the output data items produced upon successful processing.</typeparam>
public abstract class ParallelizerBase<TInput, TOutput> : IParallelizer<TInput, TOutput>, IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerBase{TInput, TOutput}"/> class.
    /// Configures engine state, metrics, cancellation tokens, rate limiter, and circuit breaker based on the provided options.
    /// </summary>
    /// <param name="options">Configuration options for the engine. If <c>null</c>, default options are applied.</param>
    protected ParallelizerBase(ParallelizerOptions? options = null)
    {
        Options = options ?? new PipelineParallelizerOptions();
        Options.Validate();
        State = new EngineState
        {
            Status = ParallelizerStatus.Idle,
            MaxDegreeOfParallelism = Options.MaxDegreeOfParallelism > 0 ? Options.MaxDegreeOfParallelism : Environment.ProcessorCount
        };
        Metrics = new ExecutionMetrics(() => Options.Skip);
        OptionalMetrics = new OptionalMetricsRegistry();
        SoftCts = CancellationTokenSourcePool.Rent();
        HardCts = CancellationTokenSourcePool.Rent();

        if (Options.RateLimit is not null)
            RateLimiter = new AsyncRateLimiter(Options.RateLimit);

        if (Options.CircuitBreaker is not null)
            CircuitBreaker = new CircuitBreaker(Options.CircuitBreaker);

        if (Options.EventBatching is not null)
        {
            Options.EventBatching.Validate();
            var opts = Options.EventBatching;
            _jobSucceededBatcher = new EventBatcher<JobResult<TInput, TOutput>>(
                batch => JobSucceededBatch?.Invoke(this, new JobSucceededBatchEventArgs<TInput, TOutput>(batch)),
                opts.MaxBatchSize,
                opts.FlushInterval,
                opts.FlushOnDispose);
            _jobFailedBatcher = new EventBatcher<JobError<TInput>>(
                batch => JobFailedBatch?.Invoke(this, new JobFailedBatchEventArgs<TInput>(batch)),
                opts.MaxBatchSize,
                opts.FlushInterval,
                opts.FlushOnDispose);
            _progressChangedBatcher = new EventBatcher<JobProgressEventArgs>(
                batch => ProgressChangedBatch?.Invoke(this, new ProgressChangedBatchEventArgs(batch)),
                opts.MaxBatchSize,
                opts.FlushInterval,
                opts.FlushOnDispose);
        }
    }
    #endregion

    #region Fields
    /// <summary>
    /// Provides asynchronous rate limiting to restrict the number of executions across a configured time interval.
    /// </summary>
    protected readonly AsyncRateLimiter? RateLimiter;

    /// <summary>
    /// Provides circuit breaker functionality to temporarily halt execution if failure thresholds are exceeded.
    /// </summary>
    protected readonly CircuitBreaker? CircuitBreaker;

    /// <summary>
    /// Token source used to interrupt scheduled delays without cancelling the primary execution tokens.
    /// </summary>
    private CancellationTokenSource? _delayCts = CancellationTokenSourcePool.Rent();

    /// <summary>
    /// Lock guarding modifications of the degree of parallelism.
    /// </summary>
    private readonly object _dopLock = new object();

    /// <summary>
    /// Indicates whether this instance has been disposed.
    /// </summary>
    private bool _disposed;

    /// <summary>
    /// Event batcher for JobSucceeded events (initialized if EventBatching is enabled).
    /// </summary>
    private EventBatcher<JobResult<TInput, TOutput>>? _jobSucceededBatcher;

    /// <summary>
    /// Event batcher for JobFailed events (initialized if EventBatching is enabled).
    /// </summary>
    private EventBatcher<JobError<TInput>>? _jobFailedBatcher;

    /// <summary>
    /// Event batcher for ProgressChanged events (initialized if EventBatching is enabled).
    /// </summary>
    private EventBatcher<JobProgressEventArgs>? _progressChangedBatcher;
    #endregion

    #region Events
    /// <summary>
    /// Fired when the overall execution has finished, whether through completion, cancellation, or a fatal exception.
    /// </summary>
    public virtual event EventHandler<ParallelizerStatus>? ExecutionCompleted;

    /// <summary>
    /// Reports a successful job when event batching is disabled.
    /// </summary>
    public virtual event EventHandler<JobResult<TInput, TOutput>>? JobSucceeded;

    /// <summary>
    /// Reports a failure that will not be retried when event batching is disabled.
    /// </summary>
    public virtual event EventHandler<JobError<TInput>>? JobFailed;

    /// <summary>
    /// Reports an upcoming job retry. For pipeline stages, use <see cref="RetryPolicy.OnRetryAsync"/>.
    /// </summary>
    public virtual event EventHandler<RetryEventArgs<TInput>>? JobRetrying;

    /// <summary>
    /// Reports progress on execution paths that emit it when event batching is disabled.
    /// </summary>
    public virtual event EventHandler<JobProgressEventArgs>? ProgressChanged;

    /// <summary>
    /// Fired when a batch of job successes is ready for notification (only if EventBatching is enabled).
    /// Subscribe to this event to receive batched notifications with significantly reduced allocation overhead.
    /// </summary>
    public virtual event EventHandler<JobSucceededBatchEventArgs<TInput, TOutput>>? JobSucceededBatch;

    /// <summary>
    /// Fired when a batch of job failures is ready for notification (only if EventBatching is enabled).
    /// Subscribe to this event to receive batched notifications with significantly reduced allocation overhead.
    /// </summary>
    public virtual event EventHandler<JobFailedBatchEventArgs<TInput>>? JobFailedBatch;

    /// <summary>
    /// Fired when a batch of progress updates is ready for notification (only if EventBatching is enabled).
    /// Subscribe to this event to receive batched notifications with significantly reduced allocation overhead.
    /// </summary>
    public virtual event EventHandler<ProgressChangedBatchEventArgs>? ProgressChangedBatch;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the configuration parameters controlling the behavior of this instance.
    /// </summary>
    public ParallelizerOptions Options { get; }

    /// <summary>
    /// Gets real-time execution metrics, including success counts, failure counts, throughput (CPM), and duration.
    /// </summary>
    public ExecutionMetrics Metrics { get; }

    /// <summary>
    /// Gets the optional metrics registry for custom application-specific metrics.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Use this registry to register, access, and unregister optional metrics at runtime.
    /// Register a value provider for each additional metric you want to track.
    /// </para>
    /// <para>
    /// Example:
    /// <code>
    /// parallelizer.OptionalMetrics.RegisterMetric(
    ///     "Proxy.Alive",
    ///     () => proxyPool.AliveCount,
    ///     MetricCategory.Proxy,
    ///     description: "Number of alive proxies"
    /// );
    /// 
    /// int aliveCount = parallelizer.OptionalMetrics.GetValue&lt;int&gt;("Proxy.Alive");
    /// </code>
    /// </para>
    /// </remarks>
    public IOptionalMetricsRegistry OptionalMetrics { get; }

    /// <summary>
    /// Gets the internal runtime state of the engine, including status, concurrency levels, and pause/resume primitives.
    /// </summary>
    public EngineState State { get; }

    /// <summary>
    /// Gets the token source used to trigger soft stops (running jobs complete, new ones are rejected).
    /// </summary>
    protected CancellationTokenSource SoftCts { get; }

    /// <summary>
    /// Gets the token source used to trigger hard aborts (interrupts all active and queued jobs).
    /// </summary>
    protected CancellationTokenSource HardCts { get; }
    #endregion

    #region Methods
    // --- Execution ---

    /// <summary>
    /// The core execution loop to be implemented by derived classes (e.g., Batch, Streaming, Pipeline, or Channel parallelizers).
    /// </summary>
    /// <param name="hardToken">A token triggered when an immediate abort is requested.</param>
    /// <param name="softToken">A token triggered when a graceful stop is requested.</param>
    /// <returns>A task representing the asynchronous processing loop of the engine.</returns>
    protected abstract Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken);

    // --- Condition & Delay Helpers ---

    /// <summary>
    /// Asynchronously waits until the specified condition is verified or cancelled.
    /// The wait can be bypassed by invoking <see cref="SkipWait"/>.
    /// </summary>
    /// <param name="condition">The execution condition to wait for.</param>
    /// <param name="token">The primary cancellation token observing engine aborts.</param>
    /// <returns>A task representing the asynchronous wait operation.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="condition"/> is <c>null</c>.</exception>
    protected async Task WaitConditionAsync(ExecutionConditionBase condition, CancellationToken token)
    {
        if (condition is null) throw new ArgumentNullException(nameof(condition));

        var currentDelayToken = _delayCts?.Token ?? CancellationToken.None;
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(token, currentDelayToken);
        var context = new DefaultExecutionContext(linkedCts.Token);

        try
        {
            await condition.WaitUntilVerifiedAsync(context).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            if (token.IsCancellationRequested)
                throw; // Rethrow only if the primary cancellation token was triggered.

            // Otherwise the cancellation came from SkipWait(); resume immediately.
        }
    }

    /// <summary>
    /// Asynchronously delays execution for the specified time span (retry delays, circuit breaker cooldowns).
    /// The delay can be bypassed by invoking <see cref="SkipWait"/>.
    /// </summary>
    /// <param name="delay">The time duration to pause execution.</param>
    /// <param name="token">The primary cancellation token observing engine aborts.</param>
    /// <returns>A task representing the asynchronous delay.</returns>
    protected async Task DelayAsync(TimeSpan delay, CancellationToken token)
    {
        if (delay <= TimeSpan.Zero) return;

        var currentDelayToken = _delayCts?.Token ?? CancellationToken.None;
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(token, currentDelayToken);

        try
        {
            await Task.Delay(delay, linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            if (token.IsCancellationRequested)
                throw; // Rethrow only if the primary cancellation token was triggered.

            // Otherwise the delay was bypassed via SkipWait(); proceed immediately.
        }
    }

    /// <summary>
    /// Interrupts any active scheduled conditions or delays (start delays, retry cooldowns, delayed pause/stop),
    /// forcing the engine to continue immediately.
    /// </summary>
    public void SkipWait()
    {
        if (_disposed) return;

        var oldCts = Interlocked.Exchange(ref _delayCts, CancellationTokenSourcePool.Rent());
        if (oldCts is not null && !oldCts.IsCancellationRequested)
        {
            // Not disposed on purpose: concurrent waiters may still read its Token, and a cancelled source holds no handles.
            oldCts.Cancel();
        }
    }

    // --- Lifecycle ---

    /// <summary>
    /// Starts the parallel execution engine using a fire-and-forget pattern.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before processing begins.</param>
    public virtual void Start(ExecutionConditionBase? condition = null) => _ = StartAsync(condition);

    /// <summary>
    /// Starts the engine, awaiting any pre-condition, running the core execution, and managing lifecycle states.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before processing begins.</param>
    /// <returns>A task representing the complete execution lifecycle of the engine.</returns>
    public virtual async Task StartAsync(ExecutionConditionBase? condition = null)
    {
        try
        {
            if (condition is not null)
            {
                State.Status = ParallelizerStatus.Scheduled;
                State.PendingCondition = condition;
                try
                {
                    await WaitConditionAsync(condition, HardCts.Token).ConfigureAwait(false);
                }
                finally
                {
                    State.PendingCondition = null;
                }
            }

            State.Status = ParallelizerStatus.Starting;
            Metrics.Reset();
            Metrics.Start();
            State.Status = ParallelizerStatus.Running;

            try
            {
                await ExecuteCoreAsync(HardCts.Token, SoftCts.Token).ConfigureAwait(false);
                State.Status = ParallelizerStatus.Completed;
            }
            finally
            {
                // Cleanup handled in outer finally block
            }
        }
        catch (OperationCanceledException)
        {
            State.Status = ParallelizerStatus.Canceled;
        }
        catch (Exception)
        {
            State.Status = ParallelizerStatus.Faulted;
            throw;
        }
        finally
        {
            if (State.Status is ParallelizerStatus.Running or ParallelizerStatus.Starting or ParallelizerStatus.Scheduled)
                State.Status = ParallelizerStatus.Idle;

            Metrics.Stop();
            Options.MetricsProgress?.Report(Metrics);
            OnExecutionCompleted(State.Status);
        }
    }

    /// <summary>
    /// Requests a pause at engine checkpoints. Running delegates are not suspended.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before pausing.</param>
    public virtual void Pause(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(_ => Pause(), TaskContinuationOptions.NotOnCanceled);
            return;
        }

        if (State.Status == ParallelizerStatus.Running)
        {
            State.Status = ParallelizerStatus.Pausing;
            Metrics.PauseTimer();
            // Atomically initialize the TaskCompletionSource to block workers reaching WaitIfPausedAsync.
            Interlocked.CompareExchange(
                ref State.PauseTcs,
                new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously),
                null);
            State.Status = ParallelizerStatus.Paused;
        }
    }

    /// <summary>
    /// Asynchronously requests the engine to pause, awaiting any specified condition first.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before pausing.</param>
    /// <returns>A task representing the asynchronous pause operation.</returns>
    public virtual async Task PauseAsync(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            try { await WaitConditionAsync(condition, HardCts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            finally { State.PendingCondition = null; }
        }
        Pause();
    }

    /// <summary>
    /// Resumes the engine from a paused state, allowing blocked tasks and new workers to proceed.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before resuming.</param>
    public virtual void Resume(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(t =>
                {
                    State.PendingCondition = null;
                    if (!t.IsCanceled) Resume();
                }, TaskContinuationOptions.ExecuteSynchronously);
            return;
        }

        if (State.Status == ParallelizerStatus.Paused)
        {
            State.Status = ParallelizerStatus.Resuming;
            Metrics.ResumeTimer();
            // Atomically clear and resolve the TaskCompletionSource to unblock waiting workers.
            var tcs = Interlocked.Exchange(ref State.PauseTcs, null);
            tcs?.TrySetResult(true);
            State.Status = ParallelizerStatus.Running;
        }
    }

    /// <summary>
    /// Asynchronously resumes the engine from a paused state, awaiting any specified condition first.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before resuming.</param>
    /// <returns>A task representing the asynchronous resume operation.</returns>
    public virtual async Task ResumeAsync(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            try { await WaitConditionAsync(condition, HardCts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            finally { State.PendingCondition = null; }
        }
        Resume();
    }

    /// <summary>
    /// Initiates a graceful stop. Running jobs may finish, but no new jobs are dispatched.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before stopping.</param>
    public virtual void Stop(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(t =>
                {
                    State.PendingCondition = null;
                    if (!t.IsCanceled) Stop();
                }, TaskContinuationOptions.ExecuteSynchronously);
            return;
        }

        if (State.Status is ParallelizerStatus.Completed or ParallelizerStatus.Canceled or ParallelizerStatus.Faulted)
            return;

        State.Status = ParallelizerStatus.Stopping;

        if (!SoftCts.IsCancellationRequested) SoftCts.Cancel();
        Resume();
    }

    /// <summary>
    /// Initiates a graceful stop and asynchronously waits until all active workers have completed.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before stopping.</param>
    /// <returns>A task representing the completion of the stopping sequence.</returns>
    public virtual async Task StopAsync(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            try { await WaitConditionAsync(condition, HardCts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            finally { State.PendingCondition = null; }
        }

        Stop();
        await WaitCompletionAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Initiates an immediate hard abort. Cancels all active operations and rejects remaining jobs.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before aborting.</param>
    public virtual void Abort(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            WaitConditionAsync(condition, HardCts.Token)
                .ContinueWith(t =>
                {
                    State.PendingCondition = null;
                    if (!t.IsCanceled) Abort();
                }, TaskContinuationOptions.ExecuteSynchronously);
            return;
        }

        if (State.Status is ParallelizerStatus.Completed or ParallelizerStatus.Canceled or ParallelizerStatus.Faulted)
            return;

        State.Status = ParallelizerStatus.Stopping;

        if (!HardCts.IsCancellationRequested) HardCts.Cancel();
        if (!SoftCts.IsCancellationRequested) SoftCts.Cancel();
        Resume();
    }

    /// <summary>
    /// Initiates an immediate hard abort and asynchronously waits until the engine fully shuts down.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before aborting.</param>
    /// <returns>A task representing the completion of the aborting sequence.</returns>
    public virtual async Task AbortAsync(ExecutionConditionBase? condition = null)
    {
        if (condition is not null)
        {
            State.PendingCondition = condition;
            try { await WaitConditionAsync(condition, HardCts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            finally { State.PendingCondition = null; }
        }

        Abort();
        await WaitCompletionAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously polls until the engine reaches a terminal state (<c>Idle</c>, <c>Completed</c>, <c>Canceled</c>, or <c>Faulted</c>).
    /// </summary>
    /// <param name="cancellationToken">An optional cancellation token observing the wait operation.</param>
    /// <returns>A task representing the wait completion.</returns>
    public async Task WaitCompletionAsync(CancellationToken? cancellationToken = null)
    {
        var token = cancellationToken ?? CancellationToken.None;
        while (State.Status is not (
               ParallelizerStatus.Idle or
               ParallelizerStatus.Completed or
               ParallelizerStatus.Canceled or
               ParallelizerStatus.Faulted))
        {
            token.ThrowIfCancellationRequested();
            await Task.Delay(100, token).ConfigureAwait(false);
        }
    }

    // --- Retry ---

    /// <summary>
    /// Executes an asynchronous function returning a result, wrapped within the configured retry mechanism and execution guards.
    /// </summary>
    /// <typeparam name="TResult">The return type of the asynchronous operation.</typeparam>
    /// <param name="operation">The asynchronous delegate to execute.</param>
    /// <param name="cancellationToken">A cancellation token observing aborts during execution or retries.</param>
    /// <param name="onRetrying">Optional callback invoked before each retry attempt with the exception and attempt number.</param>
    /// <returns>The result produced by the operation.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="operation"/> is <c>null</c>.</exception>
    protected virtual async Task<TResult> ExecuteWithRetryAsync<TResult>(
        Func<CancellationToken, Task<TResult>> operation,
        CancellationToken cancellationToken = default,
        Action<Exception, int>? onRetrying = null)
    {
        if (operation is null) throw new ArgumentNullException(nameof(operation));

        var policy = Options.RetryPolicy;

        if (policy is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitGuardsAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                var result = await operation(cancellationToken).ConfigureAwait(false);
                CircuitBreaker?.RecordSuccess();
                return result;
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                RecordOperationFailure(ex);
                throw; // Handled centrally by OnJobFailed (avoids double counting).
            }
        }

        int attempts = 0;
        while (true)
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await WaitGuardsAsync(cancellationToken).ConfigureAwait(false);

                var result = await operation(cancellationToken).ConfigureAwait(false);
                CircuitBreaker?.RecordSuccess();
                return result;
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                RecordOperationFailure(ex);

                if (CircuitBreaker is not null && CircuitBreaker.IsOpen && CircuitBreaker.ActionOnOpen == CircuitBreakerAction.ThrowException)
                    throw;

                attempts++;
                Metrics.IncrementRetried();

                if (cancellationToken.IsCancellationRequested ||
                    attempts > policy.MaxRetries ||
                    (policy.ShouldRetry is not null && !policy.ShouldRetry(ex)))
                {
                    throw; // OnJobFailed handles Metrics.IncrementError().
                }

                // Invoke the retry callback if provided
                onRetrying?.Invoke(ex, attempts);

                var delayTime = policy.Delay(attempts);

                if (policy.OnRetryAsync is not null)
                {
                    var context = new RetryContext(attempts, ex, delayTime);
                    await policy.OnRetryAsync(context).ConfigureAwait(false);
                }

                if (delayTime > TimeSpan.Zero)
                    await DelayAsync(delayTime, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Executes an asynchronous operation without a return value, wrapped within the configured retry mechanism and execution guards.
    /// </summary>
    /// <param name="operation">The asynchronous delegate to execute.</param>
    /// <param name="cancellationToken">A cancellation token observing aborts during execution or retries.</param>
    /// <param name="onRetrying">Optional callback invoked before each retry attempt with the exception and attempt number.</param>
    /// <returns>A task representing the completion of the operation after all retry attempts.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="operation"/> is <c>null</c>.</exception>
    protected virtual async Task ExecuteWithRetryAsync(
        Func<CancellationToken, Task> operation,
        CancellationToken cancellationToken = default,
        Action<Exception, int>? onRetrying = null)
    {
        if (operation is null) throw new ArgumentNullException(nameof(operation));

        var policy = Options.RetryPolicy;

        if (policy is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitGuardsAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                await operation(cancellationToken).ConfigureAwait(false);
                CircuitBreaker?.RecordSuccess();
                return;
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                RecordOperationFailure(ex);
                throw;
            }
        }

        int attempts = 0;
        while (true)
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await WaitGuardsAsync(cancellationToken).ConfigureAwait(false);

                await operation(cancellationToken).ConfigureAwait(false);
                CircuitBreaker?.RecordSuccess();
                return;
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex)
            {
                RecordOperationFailure(ex);

                if (CircuitBreaker is not null && CircuitBreaker.IsOpen && CircuitBreaker.ActionOnOpen == CircuitBreakerAction.ThrowException)
                    throw;

                attempts++;
                Metrics.IncrementRetried();

                if (cancellationToken.IsCancellationRequested ||
                    attempts > policy.MaxRetries ||
                    (policy.ShouldRetry is not null && !policy.ShouldRetry(ex)))
                {
                    throw;
                }

                // Invoke the retry callback if provided
                onRetrying?.Invoke(ex, attempts);

                var delayTime = policy.Delay(attempts);

                if (policy.OnRetryAsync is not null)
                {
                    var context = new RetryContext(attempts, ex, delayTime);
                    await policy.OnRetryAsync(context).ConfigureAwait(false);
                }

                if (delayTime > TimeSpan.Zero)
                    await DelayAsync(delayTime, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    // --- Guards & Concurrency ---

    /// <summary>
    /// Evaluates execution guards (pause, circuit breaker, rate limit) before processing an item.
    /// </summary>
    /// <param name="cancellationToken">An optional cancellation token to observe during guard waits; defaults to the hard token.</param>
    /// <returns>A task representing the completion of the guard evaluations.</returns>
    protected virtual ValueTask WaitGuardsAsync(CancellationToken? cancellationToken = null)
    {
        var token = cancellationToken ?? HardCts.Token;

        // Fast path: no guards active
        if (State.PauseTcs is null &&
            (CircuitBreaker is null || !CircuitBreaker.IsOpen) &&
            RateLimiter is null)
        {
            return default;
        }

        // Slow path: need to check guards
        return WaitGuardsAsyncCore(token);
    }

    private async ValueTask WaitGuardsAsyncCore(CancellationToken token)
    {
        await WaitIfPausedAsync(token).ConfigureAwait(false);

        if (CircuitBreaker is not null && CircuitBreaker.IsOpen)
        {
            if (CircuitBreaker.ActionOnOpen == CircuitBreakerAction.PauseExecution)
            {
                var waitTime = CircuitBreaker.GetRemainingResetTime();
                if (waitTime > TimeSpan.Zero)
                {
                    State.PendingCondition = new MessageOnlyCondition($"Circuit Breaker open. Waiting {waitTime.TotalSeconds:N1}s to cool down...");
                    Metrics.PauseTimer();
                    try
                    {
                        await DelayAsync(waitTime, token).ConfigureAwait(false);
                    }
                    finally
                    {
                        Metrics.ResumeTimer();
                        State.PendingCondition = null;
                    }
                }
            }
            else
            {
                CircuitBreaker.EnsureOpenCircuits();
            }
        }

        if (RateLimiter is not null)
            await RateLimiter.WaitAsync(token).ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously suspends the caller while the engine is in a <c>Paused</c> state.
    /// </summary>
    /// <param name="cancellationToken">An optional cancellation token observing aborts while waiting; defaults to the hard token.</param>
    /// <returns>A task representing the pause evaluation.</returns>
    protected async Task WaitIfPausedAsync(CancellationToken? cancellationToken = null)
    {
        var token = cancellationToken ?? HardCts.Token;
        var tcs = State.PauseTcs;
        if (tcs is not null)
        {
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(token);
            await using var reg = linkedCts.Token.Register(() => tcs.TrySetCanceled(token));
            try
            {
                await tcs.Task.ConfigureAwait(false);
            }
            catch (TaskCanceledException)
            {
                // Cancellation is re-raised below by ThrowIfCancellationRequested when the token is actually cancelled.
            }
        }
        token.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// Synchronously suspends the calling thread while the engine is in a <c>Paused</c> state.
    /// Prefer <see cref="WaitIfPausedAsync"/> to avoid blocking threads.
    /// </summary>
    /// <param name="cancellationToken">An optional cancellation token observing aborts while waiting; defaults to the hard token.</param>
    protected void WaitIfPaused(CancellationToken? cancellationToken = null)
    {
        var token = cancellationToken ?? HardCts.Token;
        var tcs = State.PauseTcs;

        if (tcs is not null)
        {
            try
            {
                tcs.Task.Wait(token);
            }
            catch (OperationCanceledException)
            {
                // Cancellation is re-raised below by ThrowIfCancellationRequested when the token is actually cancelled.
            }
            catch (AggregateException ex)
            {
                ex.Handle(innerException => innerException is OperationCanceledException);
            }
        }

        token.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// Changes the concurrency level (degree of parallelism) synchronously.
    /// Blocks the calling thread if reducing concurrency requires waiting for active workers to finish.
    /// </summary>
    /// <param name="newValue">The target concurrency level. Must be between 1 and <see cref="EngineState.MaxDegreeOfParallelism"/>.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="newValue"/> is out of valid range.</exception>
    public virtual void ChangeDegreeOfParallelism(int newValue)
    {
        if (newValue <= 0 || newValue > State.MaxDegreeOfParallelism)
            throw new ArgumentOutOfRangeException(nameof(newValue), $"Must be between 1 and {State.MaxDegreeOfParallelism}");

        int difference;

        lock (_dopLock)
        {
            if (State.Status == ParallelizerStatus.Idle)
            {
                State.DegreeOfParallelism = newValue;
                return;
            }
            if (State.Status == ParallelizerStatus.Paused)
            {
                State.SavedDOP = newValue;
                return;
            }

            if (newValue == State.DegreeOfParallelism) return;

            difference = newValue - State.DegreeOfParallelism;
            State.DegreeOfParallelism = newValue;
        }

        if (difference > 0)
        {
            // Increase capacity by releasing additional slots into the semaphore.
            State.Semaphore?.Release(difference);
        }
        else
        {
            State.DopDecreaseRequested = true;
            try
            {
                if (State.Semaphore is not null)
                {
                    int tokensToReduce = Math.Abs(difference);
                    for (var i = 0; i < tokensToReduce; ++i)
                        State.Semaphore.Wait();
                }
            }
            finally
            {
                State.DopDecreaseRequested = false;
            }
        }
    }

    /// <summary>
    /// Changes the concurrency level (degree of parallelism) asynchronously.
    /// </summary>
    /// <param name="newValue">The target concurrency level. Must be between 1 and <see cref="EngineState.MaxDegreeOfParallelism"/>.</param>
    /// <returns>A task representing the concurrency scaling operation.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="newValue"/> is less than 1 or exceeds <see cref="EngineState.MaxDegreeOfParallelism"/>.</exception>
    public virtual async Task ChangeDegreeOfParallelismAsync(int newValue)
    {
        if (newValue <= 0 || newValue > State.MaxDegreeOfParallelism)
            throw new ArgumentOutOfRangeException(nameof(newValue), $"Must be between 1 and {State.MaxDegreeOfParallelism}");

        int difference;

        lock (_dopLock)
        {
            if (State.Status == ParallelizerStatus.Idle)
            {
                State.DegreeOfParallelism = newValue;
                return;
            }
            if (State.Status == ParallelizerStatus.Paused)
            {
                State.SavedDOP = newValue;
                return;
            }

            if (newValue == State.DegreeOfParallelism) return;

            difference = newValue - State.DegreeOfParallelism;
            State.DegreeOfParallelism = newValue;
        }

        if (difference > 0)
        {
            State.Semaphore?.Release(difference);
        }
        else
        {
            State.DopDecreaseRequested = true;
            try
            {
                if (State.Semaphore is not null)
                {
                    int tokensToReduce = Math.Abs(difference);
                    for (var i = 0; i < tokensToReduce; ++i)
                        await State.Semaphore.WaitAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                State.DopDecreaseRequested = false;
            }
        }
    }

    // --- Enqueue ---

    /// <summary>Enqueues a single job container into the execution pipeline synchronously.</summary>
    /// <param name="job">The job container to enqueue.</param>
    public abstract void Enqueue(JobContainer<TInput, TOutput> job);

    /// <summary>Enqueues a single job container into the execution pipeline asynchronously.</summary>
    /// <param name="job">The job container to enqueue.</param>
    /// <param name="cancellationToken">A cancellation token observing the enqueue operation.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    public abstract Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default);

    /// <summary>Enqueues a collection of job containers into the execution pipeline synchronously.</summary>
    /// <param name="jobs">The job containers to enqueue.</param>
    public abstract void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs);

    /// <summary>Enqueues a collection of job containers into the execution pipeline asynchronously.</summary>
    /// <param name="jobs">The job containers to enqueue.</param>
    /// <param name="cancellationToken">A cancellation token observing the enqueue operation.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    public abstract Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default);

    // --- Event Raisers ---

    /// <summary>
    /// Determines whether the current job should be skipped based on skip conditions or statistical metrics.
    /// </summary>
    /// <returns><c>true</c> if the job should be skipped; otherwise, <c>false</c>.</returns>
    protected virtual bool ShouldSkip() => Metrics.ShouldSkip();

    /// <summary>
    /// Evaluates non-null output if configured and publishes or buffers the result.
    /// </summary>
    /// <param name="input">The processed input item.</param>
    /// <param name="output">The produced output item.</param>
    /// <param name="executionTime">The time the job took to execute.</param>
    protected virtual void OnJobSucceeded(TInput input, TOutput output, TimeSpan executionTime)
    {
        // The evaluator keeps the engine agnostic to business status codes (Banned, Fail, Success).
        if (output is not null && Options.ResultEvaluator is not null)
        {
            Options.ResultEvaluator.Evaluate(output, Metrics.Custom);
        }
        // Note: When no evaluator is provided, no default result categorization is performed.
        // Applications should implement IResultEvaluator to track domain-specific result metrics.

        var result = new JobResult<TInput, TOutput>(input, output, executionTime);

        if (_jobSucceededBatcher is not null)
        {
            _jobSucceededBatcher.Add(result);
        }
        else
        {
            JobSucceeded?.Invoke(this, result);
        }
    }

    /// <summary>
    /// Publishes or buffers a job error. This method does not increment a failure counter.
    /// </summary>
    /// <param name="input">The input item whose job failed.</param>
    /// <param name="ex">The exception that caused the failure.</param>
    protected virtual void OnJobFailed(TInput input, Exception ex)
    {
        // Note: No default result categorization is performed here.
        // Applications should implement IResultEvaluator to track domain-specific error metrics.
        var error = new JobError<TInput>(input, ex, null);

        if (_jobFailedBatcher is not null)
        {
            _jobFailedBatcher.Add(error);
        }
        else
        {
            JobFailed?.Invoke(this, error);
        }
    }

    /// <summary>Raises <see cref="JobRetrying"/>.</summary>
    /// <param name="input">The input item being retried.</param>
    /// <param name="ex">The exception that triggered the retry.</param>
    /// <param name="retryIndex">The index of the upcoming retry attempt.</param>
    protected virtual void OnJobRetrying(TInput input, Exception ex, int retryIndex) =>
        JobRetrying?.Invoke(this, new RetryEventArgs<TInput>(input, ex, retryIndex));

    /// <summary>Raises <see cref="ProgressChanged"/> and reports to <see cref="ParallelizerOptions.JobProgress"/>.</summary>
    /// <param name="successful">The number of successful jobs.</param>
    /// <param name="failed">The number of failed jobs.</param>
    /// <param name="expectedTotal">The expected total number of jobs, if known.</param>
    protected virtual void OnProgressChanged(int successful, int failed, int? expectedTotal)
    {
        var args = new JobProgressEventArgs(successful, failed, expectedTotal);

        if (_progressChangedBatcher is not null)
        {
            _progressChangedBatcher.Add(args);
        }
        else
        {
            ProgressChanged?.Invoke(this, args);
        }

        Options.JobProgress?.Report(args);
    }

    /// <summary>Raises <see cref="ExecutionCompleted"/>.</summary>
    /// <param name="status">The final engine status.</param>
    protected virtual void OnExecutionCompleted(ParallelizerStatus status) =>
        ExecutionCompleted?.Invoke(this, status);



    // --- Helpers ---

    /// <summary>
    /// Records a failed operation on the circuit breaker, if configured.
    /// </summary>
    private void RecordOperationFailure(Exception ex)
    {
        CircuitBreaker?.RecordFailure();

        // Note: Proxy-related metrics should be tracked via IResultEvaluator implementations
        // that register custom metrics like "Proxy.Bad", "Proxy.Banned", etc.
    }

    // --- IDisposable ---

    /// <summary>
    /// Disposes the cancellation token sources, rate limiter, and engine state owned by this instance.
    /// </summary>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Releases the managed resources owned by this instance.
    /// </summary>
    /// <param name="disposing"><c>true</c> when called from <see cref="Dispose()"/>; otherwise, <c>false</c>.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (_disposed) return;

        _disposed = true;

        if (disposing)
        {
            if (!HardCts.IsCancellationRequested) HardCts.Cancel();
            if (!SoftCts.IsCancellationRequested) SoftCts.Cancel();

            CancellationTokenSourcePool.Return(HardCts);
            CancellationTokenSourcePool.Return(SoftCts);

            var delayCts = Interlocked.Exchange(ref _delayCts, null);
            if (delayCts is not null)
            {
                if (!delayCts.IsCancellationRequested) delayCts.Cancel();
                CancellationTokenSourcePool.Return(delayCts);
            }

            RateLimiter?.Dispose();
            State.Dispose();

            _jobSucceededBatcher?.Dispose();
            _jobFailedBatcher?.Dispose();
            _progressChangedBatcher?.Dispose();
        }
    }
    #endregion
}