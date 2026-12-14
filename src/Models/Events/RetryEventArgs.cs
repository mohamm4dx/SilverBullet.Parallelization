namespace SilverBullet.Parallelization;

/// <summary>
/// Provides detailed information about a retry attempt that occurred during
/// the execution of a parallel job.
/// </summary>
/// <typeparam name="TInput">
/// The type of the job input associated with the retry.
/// </typeparam>
public sealed class RetryEventArgs<TInput> : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="RetryEventArgs{TInput}"/> class.
    /// </summary>
    /// <param name="input">
    /// The original job input that caused the failure and triggered the retry.
    /// </param>
    /// <param name="exception">
    /// The exception that resulted in the retry attempt.
    /// </param>
    /// <param name="retryIndex">
    /// The zero-based retry attempt index. For example:
    /// 0 = first retry, 1 = second retry, and so on.
    /// </param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="exception"/> is null.</exception>
    public RetryEventArgs(TInput input, Exception exception, int retryIndex)
    {
        Input = input;
        Exception = exception ?? throw new ArgumentNullException(nameof(exception));
        RetryIndex = retryIndex;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the input value associated with the retry attempt.
    /// </summary>
    public TInput Input { get; }

    /// <summary>
    /// Gets the exception that triggered this retry attempt.
    /// </summary>
    public Exception Exception { get; }

        /// <summary>
    /// Gets the zero-based retry attempt index.
    /// </summary>
    public int RetryIndex { get; }
    #endregion
}