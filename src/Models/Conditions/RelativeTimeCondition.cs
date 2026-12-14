namespace SilverBullet.Parallelization;

/// <summary>
/// A condition that delays execution for a specific relative amount of time.
/// </summary>
public sealed class RelativeTimeCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="RelativeTimeCondition"/> class.
    /// </summary>
    /// <param name="delay">
    /// The amount of time to wait before allowing execution to proceed. 
    /// If a negative time span is provided, it is automatically evaluated as <see cref="TimeSpan.Zero"/>.
    /// </param>
    public RelativeTimeCondition(TimeSpan delay)
    {
        Delay = delay >= TimeSpan.Zero ? delay : TimeSpan.Zero;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the amount of time to wait before allowing execution to proceed.
    /// </summary>
    public TimeSpan Delay { get; }

    /// <inheritdoc/>
    public override string Description
    {
        get
        {
            if (!_targetTime.HasValue)
                return $"Waiting for {Delay:hh\\:mm\\:ss}";

            var remaining = _targetTime.Value - DateTime.Now;
            if (remaining.Ticks > 0)
                return $"Waiting: {remaining:hh\\:mm\\:ss}";

            return "Starting soon...";
        }
    }
    #endregion

    #region Fields
    private DateTime? _targetTime;
    #endregion

    #region Methods
    /// <inheritdoc/>
    public override bool Verify(IExecutionContext context) => Delay == TimeSpan.Zero;

    /// <inheritdoc/>
    public override async Task WaitUntilVerifiedAsync(IExecutionContext context)
    {
        if (Delay > TimeSpan.Zero)
        {
            _targetTime = DateTime.Now.Add(Delay);

            // Use the cancellation token provided by the execution context
            await Task.Delay(Delay, context.CancellationToken).ConfigureAwait(false);
        }
    }
    #endregion
}