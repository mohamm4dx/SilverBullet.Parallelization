namespace SilverBullet.Parallelization;

/// <summary>
/// Encapsulates the details of an error that occurred while processing a specific job.
/// </summary>
/// <typeparam name="TInput">The type of the input item.</typeparam>
public sealed class JobError<TInput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobError{TInput}"/> class.
    /// </summary>
    /// <param name="input">The item that was being processed.</param>
    /// <param name="exception">The exception that occurred.</param>
    /// <param name="errorMessage">An optional custom message describing the error.</param>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="exception"/> is <c>null</c>.</exception>
    public JobError(TInput input, Exception exception, string? errorMessage)
    {
        Input = input;
        Exception = exception ?? throw new ArgumentNullException(nameof(exception));
        ErrorMessage = errorMessage;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the item that was being processed when the error occurred.
    /// </summary>
    public TInput Input { get; }

    /// <summary>
    /// Gets the exception that was thrown during the operation.
    /// </summary>
    public Exception Exception { get; }

    /// <summary>
    /// Gets a specific error message describing the failure, or <c>null</c> if none was provided.
    /// </summary>
    public string? ErrorMessage { get; }
    #endregion
}