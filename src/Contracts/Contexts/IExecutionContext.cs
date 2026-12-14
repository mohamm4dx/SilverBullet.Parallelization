namespace SilverBullet.Parallelization;

/// <summary>
/// Represents a lightweight runtime context that provides necessary information 
/// and shared state for execution conditions during their evaluation.
/// </summary>
public interface IExecutionContext
{
    #region Properties
    /// <summary>
    /// Gets the unique identifier for the current execution or job cycle.
    /// </summary>
    string Id { get; }

    /// <summary>
    /// Gets the cancellation token used to signal that the execution process should be aborted.
    /// </summary>
    CancellationToken CancellationToken { get; }

    /// <summary>
    /// Gets a dictionary of shared properties or state data that can be accessed 
    /// by various conditions or tasks during runtime.
    /// </summary>
    IReadOnlyDictionary<string, object> SharedState { get; }
    #endregion
}