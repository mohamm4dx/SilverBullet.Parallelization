using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Exception thrown when the rate limit is exceeded and execution is blocked.
/// </summary>
[Serializable]
public class RateLimitExceededException : ParallelizerException
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitExceededException"/> class.
    /// </summary>
    public RateLimitExceededException()
        : base("Rate limit exceeded. Execution is temporarily blocked.")
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitExceededException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public RateLimitExceededException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitExceededException"/> class with rate limit details.
    /// </summary>
    /// <param name="maxItems">The maximum number of items allowed.</param>
    /// <param name="resetInterval">The reset interval duration.</param>
    /// <param name="resetTime">The time when the rate limit will reset.</param>
    public RateLimitExceededException(int maxItems, TimeSpan resetInterval, DateTime? resetTime = null)
        : base($"Rate limit of {maxItems} items per {resetInterval.TotalSeconds:F0} seconds exceeded.{(resetTime.HasValue ? $" Resets at {resetTime.Value:HH:mm:ss}." : "")}")
    {
        MaxItems = maxItems;
        ResetInterval = resetInterval;
        ResetTime = resetTime;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitExceededException"/> class with a specified error message and a reference to the inner exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public RateLimitExceededException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the maximum number of items allowed within the rate limit window.
    /// </summary>
    public int MaxItems { get; }

    /// <summary>
    /// Gets the rate limit reset interval.
    /// </summary>
    public TimeSpan ResetInterval { get; }

    /// <summary>
    /// Gets the time when the rate limit will reset and allow new executions.
    /// </summary>
    public DateTime? ResetTime { get; }
    #endregion

    #region Methods
#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="RateLimitExceededException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected RateLimitExceededException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
        MaxItems = info.GetInt32(nameof(MaxItems));
        ResetInterval = (TimeSpan)info.GetValue(nameof(ResetInterval), typeof(TimeSpan))!;
        ResetTime = (DateTime?)info.GetValue(nameof(ResetTime), typeof(DateTime?));
    }

    /// <summary>
    /// Sets the <see cref="SerializationInfo"/> with information about the exception.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    public override void GetObjectData(SerializationInfo info, StreamingContext context)
    {
        base.GetObjectData(info, context);
        info.AddValue(nameof(MaxItems), MaxItems);
        info.AddValue(nameof(ResetInterval), ResetInterval);
        info.AddValue(nameof(ResetTime), ResetTime);
    }
#endif
    #endregion
}