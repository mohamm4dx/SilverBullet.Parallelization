using System.Collections.ObjectModel;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides a default implementation of the <see cref="IExecutionContext"/> interface,
/// encapsulating runtime information, cancellation logic, and shared state.
/// </summary>
public class DefaultExecutionContext : IExecutionContext
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="DefaultExecutionContext"/> class.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token to control the execution lifecycle.</param>
    /// <param name="executionId">The unique identifier for the execution. If null or empty, a new GUID is generated.</param>
    /// <param name="sharedState">An optional dictionary containing the initial shared state.</param>
    public DefaultExecutionContext(
        CancellationToken cancellationToken = default,
        string? executionId = null,
        IDictionary<string, object>? sharedState = null)
    {
        Id = string.IsNullOrWhiteSpace(executionId)
            ? Guid.NewGuid().ToString("N")
            : executionId;

        CancellationToken = cancellationToken;

        SharedState = new ReadOnlyDictionary<string, object>(
            sharedState ?? new Dictionary<string, object>());
    }
    #endregion

    #region Properties
    /// <inheritdoc/>
    public string Id { get; }

    /// <inheritdoc/>
    public CancellationToken CancellationToken { get; }

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, object> SharedState { get; }
    #endregion
}