namespace SilverBullet.Parallelization;

/// <summary>
/// Provides a metric value with metadata (name, category, unit, description).
/// </summary>
/// <remarks>
/// This is the base interface for all metric providers. Use <see cref="IMetricProvider{T}"/>
/// for type-safe metric access.
/// </remarks>
public interface IMetricProvider
{
    #region Properties
    /// <summary>
    /// Gets the unique name of the metric.
    /// </summary>
    /// <remarks>
    /// Example: "Proxy.Alive", "Queue.Pending", "Stage.EntryTransform.ItemsProcessed".
    /// Metric names should be unique within a registry.
    /// </remarks>
    string Name { get; }

    /// <summary>
    /// Gets the category of the metric for filtering and grouping.
    /// </summary>
    /// <remarks>
    /// Categories allow observers to filter which metrics they display.
    /// Example: A console observer might show only Core + Proxy metrics.
    /// </remarks>
    MetricCategory Category { get; }

    /// <summary>
    /// Gets the unit of measurement for the metric (e.g., "ms", "%", "MB", "req/s").
    /// </summary>
    /// <remarks>
    /// Units are used for display formatting. Can be null if unitless.
    /// Examples: "ms" for latency, "%" for percentages, "MB" for memory.
    /// </remarks>
    string? Unit { get; }

    /// <summary>
    /// Gets a human-readable description of the metric.
    /// </summary>
    /// <remarks>
    /// Used for documentation and tooltips in UI. Can be null.
    /// Example: "Number of alive proxies in the proxy pool".
    /// </remarks>
    string? Description { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Gets the current value of the metric as an object.
    /// </summary>
    /// <returns>The current metric value.</returns>
    /// <remarks>
    /// This method is called each time the metric is accessed. Implementations should:
    /// - Be thread-safe
    /// - Be fast (consider caching expensive calculations)
    /// - Not throw exceptions (return default value on error)
    /// </remarks>
    object GetValue();
    #endregion
}

/// <summary>
/// Provides a strongly-typed metric value with metadata.
/// </summary>
/// <typeparam name="T">The type of the metric value (e.g., int, long, double, TimeSpan).</typeparam>
/// <remarks>
/// This interface extends <see cref="IMetricProvider"/> with type-safe value access.
/// Use this interface when you need compile-time type safety for metric values.
/// </remarks>
/// <example>
/// <code>
/// var provider = new DelegateMetricProvider&lt;int&gt;(
///     "Proxy.Alive",
///     () => proxyPool.AliveCount,
///     MetricCategory.Proxy,
///     description: "Number of alive proxies"
/// );
/// 
/// int aliveCount = provider.GetValue(); // Type-safe access
/// </code>
/// </example>
public interface IMetricProvider<T> : IMetricProvider
{
    #region Methods
    /// <summary>
    /// Gets the current value of the metric with type safety.
    /// </summary>
    /// <returns>The current metric value as type <typeparamref name="T"/>.</returns>
    /// <remarks>
    /// This method provides compile-time type safety. The return value is guaranteed
    /// to be of type <typeparamref name="T"/>.
    /// </remarks>
    new T GetValue();
    #endregion
}