using System.Diagnostics;

namespace SilverBullet.Parallelization;

/// <summary>
/// A priority-based parallelizer that processes jobs according to their priority levels.
/// Supports dynamic priority updates, starvation prevention, and fair scheduling.
/// </summary>
/// <typeparam name="TInput">The type of the input data for each job.</typeparam>
/// <typeparam name="TOutput">The type of the output data from each successful job.</typeparam>
public sealed class PriorityParallelizer<TInput, TOutput> : ParallelizerBase<TInput, TOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityParallelizer{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="options">Configuration options for the parallelizer.</param>
    /// <param name="priorityPolicy">Priority scheduling policy. If null, uses default balanced policy.</param>
    public PriorityParallelizer(ParallelizerOptions? options = null, PriorityPolicy? priorityPolicy = null)
        : base(options)
    {
        // Extract engine-specific options if provided
        if (options is PriorityParallelizerOptions priorityOptions && priorityPolicy == null)
        {
            priorityPolicy = priorityOptions.Priority;
        }

        _priorityPolicy = priorityPolicy ?? PriorityPolicy.CreateBalanced();
        _priorityPolicy.Validate();
        _priorityQueue = new PriorityQueue<JobContainer<TInput, TOutput>>();
    }
    #endregion

    #region Fields
    private readonly PriorityPolicy _priorityPolicy;
    private readonly PriorityQueue<JobContainer<TInput, TOutput>> _priorityQueue;
    private readonly Dictionary<JobContainer<TInput, TOutput>, int> _originalPriorities = new();
    private CancellationTokenSource? _starvationPreventionCts;
    private Task? _starvationPreventionTask;
    private int _activeWorkers;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the number of jobs currently waiting in the queue.
    /// </summary>
    public int PendingJobsCount => _priorityQueue.Count;

    /// <summary>
    /// Gets the priority policy used by this parallelizer.
    /// </summary>
    public PriorityPolicy PriorityPolicy => _priorityPolicy;
    #endregion

    #region Methods
    /// <summary>
    /// Enqueues a job with the specified priority.
    /// </summary>
    /// <param name="job">The job to enqueue.</param>
    /// <param name="priority">The priority level (0-10, higher = more urgent).</param>
    /// <exception cref="ArgumentNullException">Thrown when job is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when priority is out of range.</exception>
    public void Enqueue(JobContainer<TInput, TOutput> job, int priority)
    {
        ValidateCanEnqueue();

        if (job is null)
            throw new ArgumentNullException(nameof(job));

        priority = _priorityPolicy.ClampPriority(priority);

        lock (_priorityQueue)
        {
            _priorityQueue.Enqueue(job, priority);
            _originalPriorities[job] = priority;
        }

        Metrics.AddTotalCount(1);
    }

    /// <summary>
    /// Enqueues a job with default priority.
    /// </summary>
    /// <param name="job">The job to enqueue.</param>
    public override void Enqueue(JobContainer<TInput, TOutput> job)
    {
        Enqueue(job, _priorityPolicy.DefaultPriority);
    }

    /// <summary>
    /// Enqueues a job asynchronously with the specified priority.
    /// </summary>
    /// <param name="job">The job to enqueue.</param>
    /// <param name="priority">The priority level (0-10, higher = more urgent).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task EnqueueAsync(JobContainer<TInput, TOutput> job, int priority, CancellationToken cancellationToken = default)
    {
        Enqueue(job, priority);
        return Task.CompletedTask;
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
        EnqueueRange(jobs, _priorityPolicy.DefaultPriority);
    }

    /// <summary>
    /// Enqueues multiple jobs with the specified priority.
    /// </summary>
    /// <param name="jobs">The jobs to enqueue.</param>
    /// <param name="priority">The priority level for all jobs.</param>
    public void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs, int priority)
    {
        ValidateCanEnqueue();

        if (jobs is null)
            throw new ArgumentNullException(nameof(jobs));

        priority = _priorityPolicy.ClampPriority(priority);

        long addedCount = 0;

        lock (_priorityQueue)
        {
            foreach (var job in jobs)
            {
                if (job is null)
                    continue;

                _priorityQueue.Enqueue(job, priority);
                _originalPriorities[job] = priority;
                addedCount++;
            }
        }

        if (addedCount > 0)
            Metrics.AddTotalCount(addedCount);
    }

    /// <summary>
    /// Updates the priority of an existing job in the queue.
    /// </summary>
    /// <param name="job">The job whose priority to update.</param>
    /// <param name="newPriority">The new priority level.</param>
    /// <returns>True if the job was found and updated; otherwise, false.</returns>
    public bool UpdatePriority(JobContainer<TInput, TOutput> job, int newPriority)
    {
        if (job is null)
            return false;

        newPriority = _priorityPolicy.ClampPriority(newPriority);

        lock (_priorityQueue)
        {
            return _priorityQueue.UpdatePriority(job, newPriority);
        }
    }

    /// <summary>
    /// Gets the current priority of a job in the queue.
    /// </summary>
    /// <param name="job">The job to query.</param>
    /// <param name="priority">The current priority, or default if job not found.</param>
    /// <returns>True if the job was found; otherwise, false.</returns>
    public bool TryGetPriority(JobContainer<TInput, TOutput> job, out int priority)
    {
        if (job is null)
        {
            priority = default;
            return false;
        }

        lock (_priorityQueue)
        {
            return _priorityQueue.TryGetPriority(job, out priority);
        }
    }

    /// <inheritdoc />
    public override Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default)
    {
        EnqueueRange(jobs);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    protected override async Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        // Start starvation prevention if enabled
        if (_priorityPolicy.StarvationPreventionEnabled || _priorityPolicy.FairSchedulingEnabled)
        {
            _starvationPreventionCts = CancellationTokenSource.CreateLinkedTokenSource(hardToken);
            _starvationPreventionTask = Task.Run(() => StarvationPreventionLoop(_starvationPreventionCts.Token), hardToken);
        }

        var workerTasks = ListPool<Task>.Rent();

        try
        {
            // Start worker tasks
            for (int i = 0; i < State.MaxDegreeOfParallelism; i++)
            {
                workerTasks.Add(Task.Run(async () => await WorkerLoopAsync(hardToken, softToken).ConfigureAwait(false), hardToken));
            }

            // Wait for all workers to complete
            await Task.WhenAll(workerTasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(workerTasks);
            // Stop starvation prevention
            if (_starvationPreventionCts != null)
            {
                _starvationPreventionCts.Cancel();
                if (_starvationPreventionTask != null)
                {
                    try
                    {
                        await _starvationPreventionTask.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        // Expected
                    }
                }
                _starvationPreventionCts.Dispose();
            }
        }
    }

    private async Task WorkerLoopAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        Interlocked.Increment(ref _activeWorkers);

        try
        {
            while (!hardToken.IsCancellationRequested)
            {
                JobContainer<TInput, TOutput>? job;

                lock (_priorityQueue)
                {
                    if (!_priorityQueue.TryDequeue(out job))
                    {
                        break; // No more jobs
                    }
                    _originalPriorities.Remove(job);
                }

                try
                {
                    await ProcessJobInternalAsync(job, new JobContext(hardToken), hardToken).ConfigureAwait(false);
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

    private async Task StarvationPreventionLoop(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_priorityPolicy.PriorityBoostInterval, cancellationToken).ConfigureAwait(false);

                if (_priorityPolicy.StarvationPreventionEnabled)
                {
                    ApplyStarvationPrevention();
                }

                if (_priorityPolicy.FairSchedulingEnabled)
                {
                    ApplyFairScheduling();
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private void ApplyStarvationPrevention()
    {
        List<(JobContainer<TInput, TOutput> Job, int Priority, TimeSpan WaitTime)> starvingItems;

        lock (_priorityQueue)
        {
            starvingItems = _priorityQueue.GetStarvingItems(_priorityPolicy.StarvationThreshold);
        }

        foreach (var item in starvingItems)
        {
            var boostAmount = (int)(item.WaitTime.TotalSeconds / _priorityPolicy.PriorityBoostInterval.TotalSeconds) * _priorityPolicy.PriorityBoostAmount;
            var newPriority = _priorityPolicy.ClampPriority(item.Priority + boostAmount);

            lock (_priorityQueue)
            {
                _priorityQueue.UpdatePriority(item.Job, newPriority);
            }
        }
    }

    private void ApplyFairScheduling()
    {
        List<(JobContainer<TInput, TOutput> Job, int Priority, TimeSpan WaitTime)> starvingItems;

        lock (_priorityQueue)
        {
            starvingItems = _priorityQueue.GetStarvingItems(_priorityPolicy.MaxLowPriorityWaitTime);
        }

        // Force these items to maximum priority
        foreach (var item in starvingItems)
        {
            lock (_priorityQueue)
            {
                _priorityQueue.UpdatePriority(item.Job, _priorityPolicy.MaxPriority);
            }
        }
    }

    private void ValidateCanEnqueue()
    {
        if (State.Status != ParallelizerStatus.Idle && State.Status != ParallelizerStatus.Scheduled)
        {
            throw new InvalidOperationException(
                "PriorityParallelizer requires all jobs to be added BEFORE " +
                "the engine is started. Please add jobs while the status is Idle.");
        }
    }

    private async Task ProcessJobInternalAsync(JobContainer<TInput, TOutput> job, JobContext context, CancellationToken cancellationToken)
    {
        CancellationToken jobCancellationToken = cancellationToken;
        CancellationTokenSource? timeoutCts = null;
        TimeSpan? timeout = Options?.JobTimeout;
        bool measureTime = Options?.MeasureJobExecutionTime == true;

        if (timeout.HasValue && timeout.Value > TimeSpan.Zero)
        {
            timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(timeout.Value);
            jobCancellationToken = timeoutCts.Token;
            context = new JobContext(jobCancellationToken);
        }

        long startTimestamp = measureTime ? Stopwatch.GetTimestamp() : 0;

        try
        {
            TOutput result = await ExecuteWithRetryAsync(
                async _ => await job.Workload(job.Input, context).ConfigureAwait(false),
                jobCancellationToken,
                onRetrying: (ex, attempt) => OnJobRetrying(job.Input, ex, attempt)).ConfigureAwait(false);

            TimeSpan executionTime = measureTime ? StopwatchUtils.GetElapsedTime(startTimestamp) : TimeSpan.Zero;

            OnJobSucceeded(job.Input, result, executionTime);
        }
        catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true && !cancellationToken.IsCancellationRequested)
        {
            TimeSpan executionTime = measureTime ? StopwatchUtils.GetElapsedTime(startTimestamp) : TimeSpan.Zero;
            var timeoutEx = new JobTimeoutException(timeout.GetValueOrDefault(), executionTime);

            CircuitBreaker?.RecordFailure();
            OnJobFailed(job.Input, timeoutEx);
        }
        catch (OperationCanceledException)
        {
            // Canceled globally; let the caller stop.
            throw;
        }
        catch (Exception ex)
        {
            OnJobFailed(job.Input, ex);
        }
        finally
        {
            timeoutCts?.Dispose();
        }
    }

    /// <inheritdoc />
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _starvationPreventionCts?.Dispose();
        }

        base.Dispose(disposing);
    }
    #endregion
}