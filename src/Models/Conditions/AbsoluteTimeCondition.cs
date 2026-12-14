namespace SilverBullet.Parallelization;

/// <summary>
/// A condition that suspends execution until a specific absolute date and time (UTC) is reached.
/// </summary>
public sealed class AbsoluteTimeCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="AbsoluteTimeCondition"/> class.
    /// The provided date and time will be automatically converted to Coordinated Universal Time (UTC)
    /// to ensure consistent evaluation across different time zones.
    /// </summary>
    /// <param name="executeAtUtc">The exact absolute date and time when the execution should be permitted.</param>
    public AbsoluteTimeCondition(DateTime executeAtUtc)
    {
        ExecuteAtUtc = executeAtUtc.ToUniversalTime();
    }
    #endregion

    #region Constants
    // Task.Delay accepts at most int.MaxValue milliseconds (about 24.8 days).
    private static readonly TimeSpan MaxDelay = TimeSpan.FromMilliseconds(int.MaxValue);
    #endregion

    #region Properties
    /// <summary>
    /// Gets the exact absolute date and time (UTC) when the execution should be permitted.
    /// </summary>
    public DateTime ExecuteAtUtc { get; }

    /// <inheritdoc/>
    public override string Description
    {
        get
        {
            // Use UtcNow to match ExecuteAtUtc. Total hours avoid wrapping values above 24 hours.
            var remaining = ExecuteAtUtc - DateTime.UtcNow;
            if (remaining <= TimeSpan.Zero)
                return "Starting soon...";

            return $"Waiting to start in {(int)remaining.TotalHours:00}:{remaining:mm\\:ss}";
        }
    }
    #endregion

    #region Methods
    /// <inheritdoc/>
    public override bool Verify(IExecutionContext context) => DateTime.UtcNow >= ExecuteAtUtc;

    /// <inheritdoc/>
    public override async Task WaitUntilVerifiedAsync(IExecutionContext context)
    {
        // Loop because Task.Delay may return slightly early and may not accept very long delays.
        while (!Verify(context))
        {
            TimeSpan remaining = ExecuteAtUtc - DateTime.UtcNow;
            TimeSpan delay = remaining > MaxDelay ? MaxDelay : remaining;

            await Task.Delay(delay, context.CancellationToken).ConfigureAwait(false);
        }
    }
    #endregion
}