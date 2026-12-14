using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Exception thrown when the circuit breaker is in an open state and execution is blocked.
/// </summary>
[Serializable]
public class CircuitBreakerOpenException : ParallelizerException
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class.
    /// </summary>
    public CircuitBreakerOpenException()
        : base("Circuit breaker is open. Execution is temporarily blocked.")
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public CircuitBreakerOpenException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class with failure count and reset time.
    /// </summary>
    /// <param name="failureCount">The number of consecutive failures.</param>
    /// <param name="resetTime">The time when the circuit breaker will attempt to reset.</param>
    public CircuitBreakerOpenException(int failureCount, DateTime? resetTime = null)
        : base($"Circuit breaker is open after {failureCount} consecutive failures. Execution is temporarily blocked.")
    {
        FailureCount = failureCount;
        ResetTime = resetTime;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class with a specified error message and a reference to the inner exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public CircuitBreakerOpenException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the number of consecutive failures that caused the circuit breaker to open.
    /// </summary>
    public int FailureCount { get; }

    /// <summary>
    /// Gets the time when the circuit breaker will attempt to transition to half-open state.
    /// </summary>
    public DateTime? ResetTime { get; }
    #endregion

    #region Methods
#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected CircuitBreakerOpenException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
        FailureCount = info.GetInt32(nameof(FailureCount));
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
        info.AddValue(nameof(FailureCount), FailureCount);
        info.AddValue(nameof(ResetTime), ResetTime);
    }
#endif
    #endregion
}