namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options for event batching to optimize allocation and invocation overhead
/// in high-throughput scenarios where thousands of events are raised per second.
/// </summary>
public sealed class EventBatchingOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="EventBatchingOptions"/> class with default settings.
    /// </summary>
    public EventBatchingOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="EventBatchingOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxBatchSize">Maximum number of events per batch.</param>
    /// <param name="flushInterval">Time interval for automatic batch flushing.</param>
    public EventBatchingOptions(int maxBatchSize, TimeSpan flushInterval)
    {
        MaxBatchSize = maxBatchSize;
        FlushInterval = flushInterval;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the maximum number of events that will be buffered before the batch is automatically flushed.
    /// Default is 100 events.
    /// </summary>
    public int MaxBatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the time interval at which pending events are automatically flushed,
    /// even if the batch size has not been reached.
    /// Default is 50 milliseconds.
    /// </summary>
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets a value indicating whether pending events should be flushed when the parallelizer is disposed.
    /// Default is true to ensure no events are lost.
    /// </summary>
    public bool FlushOnDispose { get; set; } = true;
    #endregion

    #region Methods
    /// <summary>
    /// Validates the event batching options to ensure they are within acceptable ranges.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when any option is invalid.</exception>
    public void Validate()
    {
        if (MaxBatchSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(MaxBatchSize), "Max batch size must be greater than zero.");

        if (FlushInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(FlushInterval), "Flush interval must be a positive duration.");
    }
    #endregion
}