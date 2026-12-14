using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Exception thrown when a job execution fails during parallel processing.
/// </summary>
[Serializable]
public class JobExecutionException : ParallelizerException
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="JobExecutionException"/> class.
    /// </summary>
    public JobExecutionException()
        : base("Job execution failed.")
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobExecutionException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public JobExecutionException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobExecutionException"/> class with job details.
    /// </summary>
    /// <param name="jobId">The identifier of the failed job.</param>
    /// <param name="attemptCount">The number of attempts made.</param>
    /// <param name="innerException">The underlying exception that caused the failure.</param>
    public JobExecutionException(string? jobId, int attemptCount, Exception innerException)
        : base($"Job '{jobId ?? "Unknown"}' failed after {attemptCount} attempt(s).", innerException)
    {
        JobId = jobId;
        AttemptCount = attemptCount;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="JobExecutionException"/> class with a specified error message and a reference to the inner exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public JobExecutionException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the identifier or description of the job that failed.
    /// </summary>
    public string? JobId { get; }

    /// <summary>
    /// Gets the number of retry attempts that were made before the final failure.
    /// </summary>
    public int AttemptCount { get; }
    #endregion

    #region Methods
#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="JobExecutionException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected JobExecutionException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
        JobId = info.GetString(nameof(JobId));
        AttemptCount = info.GetInt32(nameof(AttemptCount));
    }

    /// <summary>
    /// Sets the <see cref="SerializationInfo"/> with information about the exception.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    public override void GetObjectData(SerializationInfo info, StreamingContext context)
    {
        base.GetObjectData(info, context);
        info.AddValue(nameof(JobId), JobId);
        info.AddValue(nameof(AttemptCount), AttemptCount);
    }
#endif
    #endregion
}