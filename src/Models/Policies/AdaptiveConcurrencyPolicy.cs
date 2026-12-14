namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the configuration for adaptive concurrency control based on throughput and latency metrics.
/// </summary>
public sealed class AdaptiveConcurrencyPolicy
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="AdaptiveConcurrencyPolicy"/> class with default settings.
    /// </summary>
    public AdaptiveConcurrencyPolicy()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AdaptiveConcurrencyPolicy"/> class with specified parallelism bounds.
    /// </summary>
    /// <param name="minDegreeOfParallelism">The minimum degree of parallelism.</param>
    /// <param name="maxDegreeOfParallelism">The maximum degree of parallelism.</param>
    public AdaptiveConcurrencyPolicy(int minDegreeOfParallelism, int maxDegreeOfParallelism)
    {
        MinDegreeOfParallelism = minDegreeOfParallelism;
        MaxDegreeOfParallelism = maxDegreeOfParallelism;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the minimum degree of parallelism. Default is 1.
    /// </summary>
    public int MinDegreeOfParallelism { get; set; } = 1;

    /// <summary>
    /// Gets or sets the maximum degree of parallelism. Default is Environment.ProcessorCount * 2.
    /// </summary>
    public int MaxDegreeOfParallelism { get; set; } = Environment.ProcessorCount * 2;

    /// <summary>
    /// Gets or sets the interval at which the controller evaluates and adjusts concurrency.
    /// Default is 1 second.
    /// </summary>
    public TimeSpan AdaptationInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the target throughput in items per second.
    /// If null, throughput-based optimization is disabled. Default is null.
    /// </summary>
    public double? TargetThroughput { get; set; }

    /// <summary>
    /// Gets or sets the maximum acceptable average latency per item.
    /// If null, latency-based constraints are disabled. Default is null.
    /// </summary>
    public TimeSpan? MaxAverageLatency { get; set; }

    /// <summary>
    /// Gets or sets the size of the sampling window for calculating moving averages.
    /// Default is 100 samples.
    /// </summary>
    public int SamplingWindowSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the increment/decrement step size when adjusting parallelism.
    /// Default is 1.
    /// </summary>
    public int AdjustmentStep { get; set; } = 1;

    /// <summary>
    /// Gets or sets the minimum number of samples required before making adaptation decisions.
    /// This prevents premature adjustments during warmup. Default is 10.
    /// </summary>
    public int MinSamplesBeforeAdaptation { get; set; } = 10;
    #endregion

    #region Methods
    /// <summary>
    /// Validates the policy configuration.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when configuration values are invalid.</exception>
    public void Validate()
    {
        if (MinDegreeOfParallelism < 1)
            throw new ArgumentOutOfRangeException(nameof(MinDegreeOfParallelism), "Must be at least 1.");

        if (MaxDegreeOfParallelism < MinDegreeOfParallelism)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), "Must be greater than or equal to MinDegreeOfParallelism.");

        if (AdaptationInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(AdaptationInterval), "Must be greater than zero.");

        if (TargetThroughput.HasValue && TargetThroughput.Value <= 0)
            throw new ArgumentOutOfRangeException(nameof(TargetThroughput), "Must be greater than zero when specified.");

        if (MaxAverageLatency.HasValue && MaxAverageLatency.Value <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(MaxAverageLatency), "Must be greater than zero when specified.");

        if (SamplingWindowSize < 1)
            throw new ArgumentOutOfRangeException(nameof(SamplingWindowSize), "Must be at least 1.");

        if (AdjustmentStep < 1)
            throw new ArgumentOutOfRangeException(nameof(AdjustmentStep), "Must be at least 1.");

        if (MinSamplesBeforeAdaptation < 1)
            throw new ArgumentOutOfRangeException(nameof(MinSamplesBeforeAdaptation), "Must be at least 1.");
    }

    /// <summary>
    /// Creates a default policy with throughput optimization enabled.
    /// </summary>
    /// <param name="targetThroughput">The target throughput in items per second.</param>
    /// <returns>A configured <see cref="AdaptiveConcurrencyPolicy"/> instance.</returns>
    public static AdaptiveConcurrencyPolicy CreateThroughputOptimized(double targetThroughput)
    {
        return new AdaptiveConcurrencyPolicy
        {
            TargetThroughput = targetThroughput,
            MinDegreeOfParallelism = 1,
            MaxDegreeOfParallelism = Environment.ProcessorCount * 2
        };
    }

    /// <summary>
    /// Creates a default policy with latency constraint enabled.
    /// </summary>
    /// <param name="maxAverageLatency">The maximum acceptable average latency per item.</param>
    /// <returns>A configured <see cref="AdaptiveConcurrencyPolicy"/> instance.</returns>
    public static AdaptiveConcurrencyPolicy CreateLatencyConstrained(TimeSpan maxAverageLatency)
    {
        return new AdaptiveConcurrencyPolicy
        {
            MaxAverageLatency = maxAverageLatency,
            MinDegreeOfParallelism = 1,
            MaxDegreeOfParallelism = Environment.ProcessorCount * 2
        };
    }
    #endregion
}