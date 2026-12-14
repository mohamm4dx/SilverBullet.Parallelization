using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Base exception class for all parallelization-related exceptions.
/// </summary>
[Serializable]
public class ParallelizerException : Exception
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerException"/> class.
    /// </summary>
    public ParallelizerException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public ParallelizerException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerException"/> class with a specified error message and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public ParallelizerException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="ParallelizerException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data about the exception being thrown.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information about the source or destination.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected ParallelizerException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
    }
#endif
    #endregion
}