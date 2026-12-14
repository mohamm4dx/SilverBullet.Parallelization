namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the core contract for parallel execution engines.
/// Provides mechanisms for state management, metrics tracking, event handling, 
/// job queuing, and comprehensive lifecycle control.
/// </summary>
/// <typeparam name="TInput">The type of input data processed by the parallelizer.</typeparam>
/// <typeparam name="TOutput">The type of output data produced by the parallelizer.</typeparam>
public interface IParallelizer<TInput, TOutput> : IParallelizerLifecycle, IParallelizerLifecycleAsync, IDisposable
{
    #region Properties
    /// <summary>
    /// Gets the configuration options applied to this parallelizer instance.
    /// </summary>
    ParallelizerOptions Options { get; }

    /// <summary>
    /// Gets run metrics and custom counters. Use result and error events to count individual outcomes.
    /// </summary>
    ExecutionMetrics Metrics { get; }

    /// <summary>
    /// Manages the operational state, concurrency limits (Degree of Parallelism), and synchronization primitives.
    /// </summary>
    EngineState State { get; }
    #endregion

    #region Events
    /// <summary>
    /// Raised when the parallelizer completely finishes its execution, 
    /// whether successfully, due to cancellation, or because of a fault.
    /// </summary>
    event EventHandler<ParallelizerStatus>? ExecutionCompleted;

    /// <summary>
    /// Raised for a successful job when event batching is disabled.
    /// </summary>
    event EventHandler<JobResult<TInput, TOutput>>? JobSucceeded;

    /// <summary>
    /// Raised for a failed job that will not be retried when event batching is disabled.
    /// </summary>
    event EventHandler<JobError<TInput>>? JobFailed;

    /// <summary>
    /// Raised before a retry on engines that report job retries. For pipeline stages, use <see cref="RetryPolicy.OnRetryAsync"/>.
    /// </summary>
    event EventHandler<RetryEventArgs<TInput>>? JobRetrying;

    /// <summary>
    /// Reports progress on execution paths that emit it when event batching is disabled.
    /// </summary>
    event EventHandler<JobProgressEventArgs>? ProgressChanged;
    #endregion

    #region Methods
    // --- Lifecycle Control & Awaiters ---
    /// <summary>
    /// Waits for a terminal engine status. Await the original run task to observe engine faults.
    /// </summary>
    /// <param name="cancellationToken">An optional cancellation token to observe while waiting.</param>
    /// <returns>A task representing the wait operation.</returns>
    Task WaitCompletionAsync(CancellationToken? cancellationToken = null);

    // --- Job Management (Enqueueing) ---

    /// <summary>
    /// Enqueues a single job container into the workload.
    /// </summary>
    /// <param name="job">The job container to process.</param>
    void Enqueue(JobContainer<TInput, TOutput> job);

    /// <summary>
    /// Asynchronously enqueues a single job container into the workload.
    /// </summary>
    /// <param name="job">The job container to process.</param>
    /// <param name="cancellationToken">Cancellation token to observe during enqueueing.</param>
    /// <returns>A task representing the enqueue operation.</returns>
    Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default);

    /// <summary>
    /// Enqueues a collection of job containers into the workload.
    /// </summary>
    /// <param name="jobs">The collection of jobs to process.</param>
    void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs);

    /// <summary>
    /// Asynchronously enqueues a collection of job containers into the workload.
    /// </summary>
    /// <param name="jobs">The collection of jobs to process.</param>
    /// <param name="cancellationToken">Cancellation token to observe during enqueueing.</param>
    /// <returns>A task representing the enqueue operation.</returns>
    Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default);

    // --- Dynamic Configuration Adjustments ---

    /// <summary>
    /// Changes the degree of parallelism (concurrent workers limit) at runtime synchronously.
    /// </summary>
    /// <param name="newValue">The new maximum degree of parallelism to set.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if the new value is zero or negative.</exception>
    void ChangeDegreeOfParallelism(int newValue);

    /// <summary>
    /// Asynchronously changes the degree of parallelism (concurrent workers limit) at runtime.
    /// </summary>
    /// <param name="newValue">The new maximum degree of parallelism to set.</param>
    /// <returns>A task representing the asynchronous adjustment operation.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if the new value is zero or negative.</exception>
    Task ChangeDegreeOfParallelismAsync(int newValue);
    #endregion
}