namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options specific to <see cref="StreamingParallelizer{TInput, TOutput}"/>.
/// Extends base options with backpressure management capabilities for streaming scenarios.
/// </summary>
public sealed class StreamingParallelizerOptions : ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="StreamingParallelizerOptions"/> class with default settings.
    /// </summary>
    public StreamingParallelizerOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="StreamingParallelizerOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    public StreamingParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
        : base(maxDegreeOfParallelism, skip, retryPolicy)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the policy for managing backpressure when the queue approaches capacity.
    /// Controls overflow behavior and flow control for streaming IAsyncEnumerable sources.
    /// </summary>
    public BackpressurePolicy? Backpressure { get; set; }
    #endregion
}