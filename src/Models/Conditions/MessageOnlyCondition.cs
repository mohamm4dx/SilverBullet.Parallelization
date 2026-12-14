namespace SilverBullet.Parallelization;

/// <summary>
/// Represents a read-only, informational execution condition.
/// This condition is inherently and immediately verified, meaning it does not block execution by itself. 
/// It is primarily used to inject ad-hoc status messages (e.g., cooldown timers, rate-limit delays) 
/// into the engine's state, allowing the UI to display real-time wait reasons to the user.
/// </summary>
public sealed class MessageOnlyCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageOnlyCondition"/> class with the specified message.
    /// </summary>
    /// <param name="message">The description or message to be broadcasted to the user interface.</param>
    /// <exception cref="ArgumentNullException">Thrown when the provided message is null or whitespace.</exception>
    public MessageOnlyCondition(string message)
    {
        if (string.IsNullOrWhiteSpace(message))
            throw new ArgumentNullException(nameof(message), "Display message cannot be null or whitespace.");

        _message = message;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets a human-readable description of the condition, useful for UI reporting.
    /// </summary>
    public override string Description => _message;
    #endregion

    #region Fields
    private readonly string _message;
    #endregion

    #region Methods
    /// <summary>
    /// Evaluates the condition. Since this is purely an informational condition, it is always considered met.
    /// </summary>
    /// <param name="context">The lightweight context containing runtime execution state.</param>
    /// <returns>Always returns <c>true</c>.</returns>
    public override bool Verify(IExecutionContext context) => true;

    /// <summary>
    /// Simulates the verification process. Since this is an informational condition, 
    /// it bypasses any actual waiting and completes synchronously.
    /// </summary>
    /// <param name="context">The lightweight context containing runtime execution state.</param>
    /// <returns>A successfully completed task.</returns>
    public override Task WaitUntilVerifiedAsync(IExecutionContext context) => Task.CompletedTask;
    #endregion
}