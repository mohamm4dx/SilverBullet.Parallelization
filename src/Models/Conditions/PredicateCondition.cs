namespace SilverBullet.Parallelization;

/// <summary>
/// A condition that periodically evaluates a custom boolean function and proceeds
/// only when the function returns true. Excellent for complex state checking.
/// </summary>
public sealed class PredicateCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PredicateCondition"/> class.
    /// </summary>
    /// <param name="predicate">The condition to evaluate.</param>
    /// <param name="pollingInterval">The interval between evaluations. Defaults to 100ms.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="predicate"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="pollingInterval"/> is zero or negative.</exception>
    public PredicateCondition(Func<bool> predicate, TimeSpan? pollingInterval = null)
    {
        _predicate = predicate ?? throw new ArgumentNullException(nameof(predicate));

        var interval = pollingInterval ?? TimeSpan.FromMilliseconds(100);

        if (interval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(pollingInterval), "Polling interval must be strictly greater than zero.");
        }

        _pollingInterval = interval;
    }
    #endregion

    #region Fields
    private readonly Func<bool> _predicate;
    private readonly TimeSpan _pollingInterval;
    #endregion

    #region Properties
    /// <inheritdoc/>
    public override string Description => "Waiting for custom condition to be met...";
    #endregion

    #region Methods
    /// <inheritdoc/>
    public override bool Verify(IExecutionContext context)
    {
        return _predicate();
    }

    /// <inheritdoc/>
    public override async Task WaitUntilVerifiedAsync(IExecutionContext context)
    {
        CancellationToken cancellationToken = context?.CancellationToken ?? CancellationToken.None;

        cancellationToken.ThrowIfCancellationRequested();

#if NET6_0_OR_GREATER
        using var timer = new PeriodicTimer(_pollingInterval);
        while (!_predicate())
        {
            if (!await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                break;
            }
        }
#else
        while (!_predicate())
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Delay(_pollingInterval, cancellationToken).ConfigureAwait(false);
        }
#endif
    }
    #endregion
}