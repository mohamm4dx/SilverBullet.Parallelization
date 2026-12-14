namespace SilverBullet.Parallelization;

/// <summary>
/// Base configuration options for controlling the behavior of the parallel execution engine.
/// This abstract class provides common settings shared across all parallelization engines.
/// Each engine should derive its own options class with engine-specific properties.
/// </summary>
public abstract class ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerOptions"/> class with default settings.
    /// This constructor is protected to enforce derivation.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if the default settings are invalid.</exception>
    protected ParallelizerOptions()
    {
        Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerOptions"/> class with specified settings.
    /// This constructor is protected to enforce derivation.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="maxDegreeOfParallelism"/> or <paramref name="skip"/> is invalid.</exception>
    protected ParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
    {
        MaxDegreeOfParallelism = maxDegreeOfParallelism;
        Skip = skip;
        RetryPolicy = retryPolicy;

        Validate();
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the default worker limit. Pipeline applies it per stage; adaptive and unbounded
    /// Batch modes have their own concurrency rules. Defaults to <see cref="Environment.ProcessorCount"/>.
    /// </summary>
    public int MaxDegreeOfParallelism { get; set; } = Environment.ProcessorCount;

    /// <summary>
    /// Gets or sets the number of initial items to skip. The Priority engine ignores this setting.
    /// </summary>
    public long Skip { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether to measure and report the execution time for each individual job.
    /// Default is <c>false</c> to maximize performance. Enable this for testing, debugging, or profiling.
    /// </summary>
    public bool MeasureJobExecutionTime { get; set; }

    /// <summary>
    /// Gets or sets a cooperative time budget including retries. Batch, Priority and the full Channel path
    /// pass a cancellation token to the job. Enable timing to force the full Channel path.
    /// Streaming does not apply this budget. Pipeline uses it as a fallback per stage.
    /// </summary>
    public TimeSpan? JobTimeout { get; set; }

    /// <summary>
    /// Gets or sets the retry policy to be used for transient failures during job execution.
    /// </summary>
    public RetryPolicy? RetryPolicy { get; set; }

    /// <summary>
    /// Gets or sets the policy that defines how execution throughput should be throttled.
    /// </summary>
    public RateLimitPolicy? RateLimit { get; set; }

    /// <summary>
    /// Gets or sets the policy that protects the system from cascading failures.
    /// </summary>
    public CircuitBreakerPolicy? CircuitBreaker { get; set; }

    /// <summary>
    /// Gets or sets the progress target that receives the metrics at the end of the run.
    /// Recommended for UI frameworks (WPF, MAUI, etc.) so updates are marshalled back to the UI thread.
    /// </summary>
    public IProgress<ExecutionMetrics>? MetricsProgress { get; set; }

    /// <summary>
    /// Gets or sets the target for job progress reports on execution paths that emit them.
    /// Recommended for UI frameworks (WPF, MAUI, etc.) so job status updates (e.g., Hit, Custom, Fail) are marshalled back to the UI thread.
    /// </summary>
    public IProgress<JobProgressEventArgs>? JobProgress { get; set; }

    /// <summary>
    /// Gets or sets the evaluator used to analyze job outputs and update metrics accordingly.
    /// Injecting this allows custom metrics logic without modifying the core engine.
    /// </summary>
    public IResultEvaluator? ResultEvaluator { get; set; }

    /// <summary>
    /// Gets or sets the event batching configuration to reduce allocation overhead in high-throughput scenarios.
    /// When enabled, success, failure and progress events are delivered in batches. Retry and completion events are unchanged.
    /// Default is <c>null</c> (disabled).
    /// </summary>
    public EventBatchingOptions? EventBatching { get; set; }
    #endregion

    #region Methods
    /// <summary>
    /// Creates a default configuration using the optimal number of parallel tasks (<see cref="Environment.ProcessorCount"/>).
    /// Returns a <see cref="PipelineParallelizerOptions"/> as the default implementation.
    /// </summary>
    /// <returns>A new <see cref="ParallelizerOptions"/> with default settings.</returns>
    public static ParallelizerOptions CreateDefault()
    {
        return new PipelineParallelizerOptions();
    }

    /// <summary>
    /// Creates a configuration with a specific maximum degree of parallelism.
    /// Returns a <see cref="PipelineParallelizerOptions"/> as the default implementation.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <returns>A new <see cref="ParallelizerOptions"/> instance.</returns>
    public static ParallelizerOptions Create(int maxDegreeOfParallelism)
    {
        return new PipelineParallelizerOptions(maxDegreeOfParallelism);
    }

    /// <summary>
    /// Creates a configuration that throttles execution with a rate limit.
    /// Returns a <see cref="PipelineParallelizerOptions"/> as the default implementation.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="maxItems">Maximum number of items allowed per <paramref name="interval"/>.</param>
    /// <param name="interval">The time window the rate limit applies to.</param>
    /// <returns>A new <see cref="ParallelizerOptions"/> instance with a rate limit configured.</returns>
    public static ParallelizerOptions CreateRateLimited(int maxDegreeOfParallelism, int maxItems, TimeSpan interval)
    {
        return new PipelineParallelizerOptions(maxDegreeOfParallelism)
        {
            RateLimit = new RateLimitPolicy(maxItems, interval)
        };
    }

    /// <summary>
    /// Validates the base options to ensure no invalid state exists before the engine starts.
    /// Complex policies (RateLimit, CircuitBreaker) validate themselves when instantiated.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if any base option is invalid.</exception>
    public void Validate()
    {
        if (MaxDegreeOfParallelism <= 0)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), "Max degree of parallelism must be greater than zero.");

        if (Skip < 0)
            throw new ArgumentOutOfRangeException(nameof(Skip), "Skip count cannot be negative.");

        if (JobTimeout.HasValue && JobTimeout.Value <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(JobTimeout), "JobTimeout must be a positive duration.");
    }
    #endregion
}