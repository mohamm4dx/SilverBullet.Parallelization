namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options specific to <see cref="ChannelParallelizer{TInput, TOutput}"/>.
/// Extends base options with backpressure management capabilities.
/// </summary>
public sealed class ChannelParallelizerOptions : ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="ChannelParallelizerOptions"/> class with default settings.
    /// </summary>
    public ChannelParallelizerOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ChannelParallelizerOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    public ChannelParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
        : base(maxDegreeOfParallelism, skip, retryPolicy)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the policy for managing backpressure when the channel approaches capacity.
    /// Applies to asynchronous writes. Synchronous writes and TryEnqueue bypass the policy.
    /// </summary>
    public BackpressurePolicy? Backpressure { get; set; }

    /// <summary>
    /// Gets or sets the bounded capacity of the internal channel to apply backpressure.
    /// With -1 (default), the channel uses the backpressure policy's maximum queue size, or is unbounded if no policy is set.
    /// </summary>
    public int Capacity { get; set; } = -1;
    #endregion
}