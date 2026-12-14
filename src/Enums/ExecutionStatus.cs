namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the standardized execution outcomes for a bot task.
/// This enum provides a clear, high-level status for each processed item.
/// </summary>
public enum ExecutionStatus
{
    #region Values
    /// <summary>
    /// The operation completed successfully without any issues.
    /// Corresponds to old statuses like SUCCESS.
    /// </summary>
    Success,

    /// <summary>
    /// Represents a failed execution due to invalid input data.
    /// The bot logic executed correctly, but the data was rejected.
    /// Example: Invalid username/password combination.
    /// </summary>
    Bad,

    /// <summary>
    /// Represents a failed execution because the bot was blocked or flagged.
    /// This indicates an issue with the proxy, IP, or bot's fingerprint.
    /// Example: IP address banned, or a CAPTCHA was triggered and could not be solved.
    /// </summary>
    Ban,

    /// <summary>
    /// Represents a temporary failure that should be retried.
    /// The operation failed due to a transient issue like a network error or temporary server unavailability.
    /// The same input data might succeed on a subsequent attempt.
    /// </summary>
    Retry,

    /// <summary>
    /// Represents a custom status defined within the bot's script.
    /// This allows for flexible, script-specific outcomes beyond the standard statuses.
    /// The meaning is determined by the bot's configuration and logic.
    /// </summary>
    Custom,

    /// <summary>
    /// Represents a critical failure due to an unexpected exception or system error.
    /// This indicates a problem with the bot's code, the environment, or the target website's structure.
    /// The error details should be logged for debugging.
    /// </summary>
    Error,

    /// <summary>
    /// Represents an outcome that could not be definitively classified as success or failure.
    /// This requires manual review or further processing to determine the final status.
    /// Example: The login page changed, and the bot could not confirm login status.
    /// </summary>
    ToCheck
    #endregion
}