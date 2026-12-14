namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options specific to <see cref="BatchParallelizer{TInput, TOutput}"/>.
/// Extends base options with adaptive concurrency control capabilities.
/// </summary>
public sealed class BatchParallelizerOptions : ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="BatchParallelizerOptions"/> class with default settings.
    /// </summary>
    public BatchParallelizerOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="BatchParallelizerOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    public BatchParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
        : base(maxDegreeOfParallelism, skip, retryPolicy)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the policy for adaptive concurrency control based on throughput and latency metrics.
    /// Required for <see cref="BatchExecutionMode.ThroughputAdaptive"/>. Setting the policy alone does not change the execution mode.
    /// </summary>
    public AdaptiveConcurrencyPolicy? AdaptiveConcurrency { get; set; }

    /// <summary>
    /// Gets or sets the execution mode for batch processing.
    /// Defaults to <see cref="BatchExecutionMode.WorkerPool"/>.
    /// </summary>
    public BatchExecutionMode ExecutionMode { get; set; } = BatchExecutionMode.WorkerPool;

    /// <summary>
    /// Gets or sets the lower worker limit for <see cref="BatchExecutionMode.CpuAdaptive"/>.
    /// Throughput-based adjustments use the limits in <see cref="AdaptiveConcurrency"/> instead.
    /// </summary>
    public int MinDegreeOfParallelism { get; set; } = 1;
    #endregion
}