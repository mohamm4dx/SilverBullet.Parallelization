namespace SilverBullet.Parallelization;

/// <summary>
/// A composite condition that acts as a logical AND operator for multiple execution conditions.
/// It ensures that execution only proceeds when ALL encapsulated conditions are fully satisfied.
/// </summary>
public sealed class CompositeExecutionCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="CompositeExecutionCondition"/> class.
    /// </summary>
    /// <param name="conditions">An array of conditions that must all be satisfied.</param>
    /// <exception cref="ArgumentNullException">Thrown when the conditions collection is null.</exception>
    /// <exception cref="ArgumentException">Thrown when the conditions collection is empty.</exception>
    public CompositeExecutionCondition(params ExecutionConditionBase[] conditions)
    {
        if (conditions == null)
            throw new ArgumentNullException(nameof(conditions));

        if (conditions.Length == 0)
            throw new ArgumentException("At least one condition must be provided.", nameof(conditions));

        _conditions = conditions;
    }
    #endregion

    #region Properties
    /// <inheritdoc/>
    public override string Description => string.Join(" | ", _conditions.Select(c => c.Description));
    #endregion

    #region Fields
    private readonly ExecutionConditionBase[] _conditions;
    #endregion

    #region Methods
    /// <inheritdoc/>
    public override bool Verify(IExecutionContext context)
    {
        // Pass the execution context to each individual condition
        return _conditions.All(condition => condition.Verify(context));
    }

    /// <summary>
    /// Asynchronously waits until all encapsulated conditions are satisfied concurrently.
    /// </summary>
    /// <param name="context">The execution context providing runtime state and cancellation tokens.</param>
    /// <returns>A task that represents the asynchronous wait operation.</returns>
    public override async Task WaitUntilVerifiedAsync(IExecutionContext context)
    {
        // Creates a collection of tasks representing the waiting process for each individual condition.
        // We pass the context to ensure cancellation and state are properly propagated.
        var waitTasks = _conditions.Select(condition => condition.WaitUntilVerifiedAsync(context));

        // Wait for all conditions to be met concurrently.
        await Task.WhenAll(waitTasks).ConfigureAwait(false);
    }
    #endregion
}