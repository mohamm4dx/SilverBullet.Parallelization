namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options specific to <see cref="PipelineParallelizer{TInput, TOutput}"/>.
/// Extends base options with pipeline-specific configuration capabilities.
/// </summary>
public sealed class PipelineParallelizerOptions : ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineParallelizerOptions"/> class with default settings.
    /// </summary>
    public PipelineParallelizerOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineParallelizerOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    public PipelineParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
        : base(maxDegreeOfParallelism, skip, retryPolicy)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the buffer capacity between pipeline stages.
    /// Higher values increase throughput but consume more memory.
    /// Default is 2x the <see cref="ParallelizerOptions.MaxDegreeOfParallelism"/>.
    /// </summary>
    /// <remarks>
    /// Each stage uses a bounded channel to communicate with the next stage.
    /// This value determines the buffer size, providing backpressure when full.
    /// Set to null to use the default capacity (2 * MaxDegreeOfParallelism).
    /// </remarks>
    public int? StageBufferCapacity { get; set; }

    /// <summary>
    /// Gets or sets the maximum execution time allowed for each individual stage.
    /// If a stage exceeds this timeout, it will be cancelled.
    /// Default is null (no timeout).
    /// </summary>
    /// <remarks>
    /// This timeout applies per-stage, not to individual items within a stage.
    /// Use <see cref="ParallelizerOptions.JobTimeout"/> to control per-item timeouts.
    /// </remarks>
    public TimeSpan? StageTimeout { get; set; }

    /// <summary>
    /// Gets or sets whether the pipeline should continue processing remaining stages
    /// when one stage encounters an unhandled exception.
    /// Default is false (pipeline stops on first stage failure).
    /// </summary>
    /// <remarks>
    /// When true, failed items are logged but the pipeline continues.
    /// When false, the entire pipeline is cancelled on first stage failure.
    /// Individual item failures are always handled via retry policies.
    /// </remarks>
    public bool ContinueOnStageFailure { get; set; }

    /// <summary>
    /// Gets or sets whether stages should complete processing their current items
    /// before shutting down during cancellation.
    /// Default is true (graceful shutdown).
    /// </summary>
    /// <remarks>
    /// When true, cancellation allows in-flight items to complete before stage termination.
    /// When false, stages terminate immediately on cancellation, potentially losing in-flight items.
    /// </remarks>
    public bool AllowGracefulStageShutdown { get; set; } = true;

    /// <summary>
    /// Gets or sets whether detailed per-stage metrics should be collected and reported.
    /// Default is false (stage-level metrics disabled for performance).
    /// </summary>
    /// <remarks>
    /// When enabled, each stage reports throughput, latency, and queue depth metrics.
    /// This provides deep observability but adds overhead.
    /// Enable for debugging or performance analysis; disable in production for optimal performance.
    /// </remarks>
    public bool EnableStageMetrics { get; set; }

    /// <summary>
    /// Gets or sets the maximum degree of parallelism for each individual stage.
    /// Default is null (uses <see cref="ParallelizerOptions.MaxDegreeOfParallelism"/>).
    /// </summary>
    /// <remarks>
    /// When set, overrides the global MaxDegreeOfParallelism for all pipeline stages.
    /// Useful when stages have different computational requirements.
    /// For per-stage control, consider using multiple pipelines or custom stage implementations.
    /// </remarks>
    public int? PerStageMaxDegreeOfParallelism { get; set; }

    /// <summary>
    /// Gets or sets whether the pipeline should propagate the original input item
    /// through all stages for correlation and tracing purposes.
    /// Default is true (original input is preserved in <see cref="PipelineItem{TInput, TOutput}"/>).
    /// </summary>
    /// <remarks>
    /// When true, each stage receives both the transformed data and the original input.
    /// This enables correlation in logs, metrics, and error handling.
    /// Set to false to reduce memory overhead if original input tracking is not needed.
    /// </remarks>
    public bool PreserveOriginalInput { get; set; } = true;
    #endregion
}