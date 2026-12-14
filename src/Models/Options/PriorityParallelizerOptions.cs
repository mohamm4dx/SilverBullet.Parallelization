namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration options specific to <see cref="PriorityParallelizer{TInput, TOutput}"/>.
/// Extends base options with priority-based processing capabilities.
/// </summary>
public sealed class PriorityParallelizerOptions : ParallelizerOptions
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityParallelizerOptions"/> class with default settings.
    /// </summary>
    public PriorityParallelizerOptions()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityParallelizerOptions"/> class with specified settings.
    /// </summary>
    /// <param name="maxDegreeOfParallelism">Maximum concurrent tasks.</param>
    /// <param name="skip">Number of items to skip from the start.</param>
    /// <param name="retryPolicy">Policy for handling retries on failure.</param>
    public PriorityParallelizerOptions(
        int maxDegreeOfParallelism,
        long skip = 0,
        RetryPolicy? retryPolicy = null)
        : base(maxDegreeOfParallelism, skip, retryPolicy)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the policy that controls priority-based job processing behavior.
    /// Defines initial priority, priority boost intervals, and starvation prevention.
    /// </summary>
    public PriorityPolicy? Priority { get; set; }
    #endregion
}