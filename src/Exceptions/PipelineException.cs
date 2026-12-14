using System.Runtime.Serialization;

namespace SilverBullet.Parallelization;

/// <summary>
/// Exception thrown when a pipeline-related error occurs during execution.
/// </summary>
[Serializable]
public class PipelineException : ParallelizerException
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineException"/> class.
    /// </summary>
    public PipelineException()
        : base("A pipeline execution error occurred.")
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public PipelineException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineException"/> class with stage information.
    /// </summary>
    /// <param name="stageName">The name of the stage where the error occurred.</param>
    /// <param name="stageIndex">The index of the stage where the error occurred.</param>
    /// <param name="innerException">The underlying exception that caused the failure.</param>
    public PipelineException(string stageName, int stageIndex, Exception innerException)
        : base($"Pipeline stage '{stageName}' (index {stageIndex}) failed.", innerException)
    {
        StageName = stageName;
        StageIndex = stageIndex;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineException"/> class with a specified error message and a reference to the inner exception.
    /// </summary>
    /// <param name="message">The error message that explains the reason for the exception.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public PipelineException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the name or identifier of the pipeline stage where the error occurred.
    /// </summary>
    public string? StageName { get; }

    /// <summary>
    /// Gets the index of the pipeline stage where the error occurred (0-based).
    /// </summary>
    public int? StageIndex { get; }
    #endregion

    #region Methods
#if NETSTANDARD2_1
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineException"/> class with serialized data.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    [Obsolete("This API supports obsolete formatter-based serialization. It should not be called or extended by application code.")]
    protected PipelineException(SerializationInfo info, StreamingContext context)
        : base(info, context)
    {
        StageName = info.GetString(nameof(StageName));
        StageIndex = (int?)info.GetValue(nameof(StageIndex), typeof(int?));
    }

    /// <summary>
    /// Sets the <see cref="SerializationInfo"/> with information about the exception.
    /// </summary>
    /// <param name="info">The <see cref="SerializationInfo"/> that holds the serialized object data.</param>
    /// <param name="context">The <see cref="StreamingContext"/> that contains contextual information.</param>
    public override void GetObjectData(SerializationInfo info, StreamingContext context)
    {
        base.GetObjectData(info, context);
        info.AddValue(nameof(StageName), StageName);
        info.AddValue(nameof(StageIndex), StageIndex);
    }
#endif
    #endregion
}