namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the policy for backpressure management, specifying how the system handles
/// queue overflow and applies automatic throttling.
/// </summary>
public sealed class BackpressurePolicy
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="BackpressurePolicy"/> class.
    /// </summary>
    /// <param name="maxQueueSize">The maximum number of items allowed in the queue before backpressure is applied.</param>
    /// <param name="strategy">The strategy to use when the queue is full.</param>
    /// <param name="enableAdaptiveQueueSizing">Whether to enable adaptive queue sizing based on throughput.</param>
    /// <param name="minQueueSize">The minimum queue size when adaptive sizing is enabled.</param>
    /// <param name="maxAdaptiveQueueSize">The maximum queue size when adaptive sizing is enabled.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if queue sizes are invalid.</exception>
    public BackpressurePolicy(
        int maxQueueSize,
        BackpressureStrategy strategy = BackpressureStrategy.Block,
        bool enableAdaptiveQueueSizing = false,
        int minQueueSize = 10,
        int maxAdaptiveQueueSize = 10000)
    {
        if (maxQueueSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxQueueSize), "Maximum queue size must be greater than zero.");

        if (enableAdaptiveQueueSizing)
        {
            if (minQueueSize <= 0)
                throw new ArgumentOutOfRangeException(nameof(minQueueSize), "Minimum queue size must be greater than zero.");

            if (maxAdaptiveQueueSize < minQueueSize)
                throw new ArgumentOutOfRangeException(nameof(maxAdaptiveQueueSize), "Maximum adaptive queue size must be greater than or equal to minimum queue size.");

            if (maxQueueSize < minQueueSize || maxQueueSize > maxAdaptiveQueueSize)
                throw new ArgumentOutOfRangeException(nameof(maxQueueSize), "Initial queue size must be between minimum and maximum adaptive sizes.");
        }

        MaxQueueSize = maxQueueSize;
        Strategy = strategy;
        EnableAdaptiveQueueSizing = enableAdaptiveQueueSizing;
        MinQueueSize = minQueueSize;
        MaxAdaptiveQueueSize = maxAdaptiveQueueSize;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the maximum number of items allowed in the queue before backpressure is applied.
    /// </summary>
    public int MaxQueueSize { get; internal set; }

    /// <summary>
    /// Gets the strategy to use when the queue is full.
    /// </summary>
    public BackpressureStrategy Strategy { get; }

    /// <summary>
    /// Gets a value indicating whether adaptive queue sizing is enabled.
    /// </summary>
    public bool EnableAdaptiveQueueSizing { get; }

    /// <summary>
    /// Gets the minimum queue size when adaptive sizing is enabled.
    /// </summary>
    public int MinQueueSize { get; }

    /// <summary>
    /// Gets the maximum queue size when adaptive sizing is enabled.
    /// </summary>
    public int MaxAdaptiveQueueSize { get; }
    #endregion
}