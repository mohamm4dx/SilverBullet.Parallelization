namespace SilverBullet.Parallelization;

/// <summary>
/// Provides contextual information about a specific retry attempt during a failed operation.
/// This context is passed to callbacks to help make decisions or log details about the retry.
/// </summary>
public sealed class RetryContext
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="RetryContext"/> class.
    /// </summary>
    /// <param name="attempt">The current retry attempt number.</param>
    /// <param name="exception">The exception that triggered the retry.</param>
    /// <param name="delay">The delay duration before the next attempt.</param>
    public RetryContext(int attempt, Exception exception, TimeSpan delay)
    {
        Attempt = attempt;
        Exception = exception;
        Delay = delay;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the current retry attempt number (1-based index).
    /// For example, a value of 1 means this is the first retry attempt after the initial failure.
    /// </summary>
    public int Attempt { get; }

    /// <summary>
    /// Gets the exception that caused the operation to fail and triggered this retry attempt.
    /// </summary>
    public Exception Exception { get; }

    /// <summary>
    /// Gets the time interval that the system will wait before executing the next attempt.
    /// </summary>
    public TimeSpan Delay { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Returns a string that represents the current retry context, making it ideal for logging.
    /// </summary>
    /// <returns>A formatted string containing the attempt number, delay duration, and exception details.</returns>
    public override string ToString()
    {
        // Extracting exception details safely
        var exceptionType = Exception?.GetType().Name ?? "UnknownException";
        var exceptionMessage = Exception?.Message ?? "No error message provided.";

        // Formatting the delay cleanly (e.g., "1500ms" or "2.5s")
        var formattedDelay = Delay.TotalSeconds >= 1
            ? $"{Delay.TotalSeconds:F2}s"
            : $"{Delay.TotalMilliseconds:N0}ms";

        return $"[Attempt {Attempt}] Waiting {formattedDelay} before next retry. Error: {exceptionType} -> {exceptionMessage}";
    }
    #endregion
}