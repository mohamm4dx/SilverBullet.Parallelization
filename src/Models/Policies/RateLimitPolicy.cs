namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the policy for rate limiting, specifying the maximum number of operations
/// allowed within a specific time interval.
/// </summary>
public sealed class RateLimitPolicy
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitPolicy"/> class.
    /// </summary>
    /// <param name="maxItems">The maximum number of operations allowed per interval.</param>
    /// <param name="resetInterval">The time interval after which a consumed slot is released.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if maxItems or resetInterval are invalid.</exception>
    public RateLimitPolicy(int maxItems, TimeSpan resetInterval)
    {
        if (maxItems <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxItems), "Maximum items must be greater than zero.");

        if (resetInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(resetInterval), "Reset interval must be a positive duration.");

        MaxItems = maxItems;
        ResetInterval = resetInterval;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the maximum number of operations allowed per interval.
    /// </summary>
    public int MaxItems { get; }

    /// <summary>
    /// Gets the time interval after which a consumed slot is released.
    /// </summary>
    public TimeSpan ResetInterval { get; }
    #endregion
}