using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Exception thrown when a job execution exceeds the configured timeout period.
/// </summary>
[Serializable]
public class JobTimeoutException : JobExecutionException
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class.
    /// </summary>
    public JobTimeoutException()
        : base("Job execution exceeded the configured timeout.")
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public JobTimeoutException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with timeout details.
    /// </summary>
    /// <param name="timeout">The timeout duration that was exceeded.</param>
    public JobTimeoutException(TimeSpan timeout)
        : base($"Job execution exceeded the configured timeout of {timeout.TotalSeconds:F2} seconds.")
    {
        Timeout = timeout;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with timeout and elapsed time.
    /// </summary>
    /// <param name="timeout">The timeout duration that was exceeded.</param>
    /// <param name="elapsedTime">The actual elapsed time before timeout.</param>
    public JobTimeoutException(TimeSpan timeout, TimeSpan elapsedTime)
        : base($"Job execution exceeded the configured timeout of {timeout.TotalSeconds:F2} seconds (elapsed: {elapsedTime.TotalSeconds:F2}s).")
    {
        Timeout = timeout;
        ElapsedTime = elapsedTime;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with job details and timeout.
    /// </summary>
    /// <param name="jobId">The identifier of the timed-out job.</param>
    /// <param name="timeout">The timeout duration that was exceeded.</param>
    /// <param name="elapsedTime">The actual elapsed time before timeout.</param>
    public JobTimeoutException(string? jobId, TimeSpan timeout, TimeSpan? elapsedTime = null)
        : base($"Job '{jobId ?? "Unknown"}' execution exceeded the configured timeout of {timeout.TotalSeconds:F2} seconds{(elapsedTime.HasValue ? $" (elapsed: {elapsedTime.Value.TotalSeconds:F2}s)" : "")}.")
    {
        Timeout = timeout;
        ElapsedTime = elapsedTime;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with a specified error message and a reference to the inner exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public JobTimeoutException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the timeout duration that was exceeded.
    /// </summary>
    public TimeSpan Timeout { get; }

    /// <summary>
    /// Gets the actual elapsed time before the timeout was triggered.
    /// </summary>
    public TimeSpan? ElapsedTime { get; }
    #endregion

    #region Methods
#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="JobTimeoutException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected JobTimeoutException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
        Timeout = (TimeSpan)info.GetValue(nameof(Timeout), typeof(TimeSpan))!;
        ElapsedTime = (TimeSpan?)info.GetValue(nameof(ElapsedTime), typeof(TimeSpan?));
    }

    /// <summary>
    /// Sets the <see cref="SerializationInfo"/> with information about the exception.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    public override void GetObjectData(SerializationInfo info, StreamingContext context)
    {
        base.GetObjectData(info, context);
        info.AddValue(nameof(Timeout), Timeout);
        info.AddValue(nameof(ElapsedTime), ElapsedTime);
    }
#endif
    #endregion
}