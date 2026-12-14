using System.Diagnostics.CodeAnalysis;

namespace SilverBullet.Parallelization;

/// <summary>
/// Registry for optional metrics that can be registered, accessed, and unregistered at runtime.
/// </summary>
/// <remarks>
/// <para>
/// Register custom metrics with value providers that are evaluated when read.
/// </para>
/// <para>
/// Thread-safety: All methods are thread-safe and can be called concurrently.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// // Register a metric
/// registry.RegisterMetric("Proxy.Alive", () => proxyPool.AliveCount, MetricCategory.Proxy);
/// 
/// // Access the metric
/// if (registry.TryGetValue("Proxy.Alive", out int aliveCount))
/// {
///     Console.WriteLine($"Alive proxies: {aliveCount}");
/// }
/// 
/// // Unregister when no longer needed
/// registry.UnregisterMetric("Proxy.Alive");
/// </code>
/// </example>
public interface IOptionalMetricsRegistry
{
    #region Methods
    // --- Registration ---

    /// <summary>
    /// Registers a metric with a value provider.
    /// </summary>
    /// <typeparam name="T">The type of the metric value.</typeparam>
    /// <param name="name">The unique name of the metric.</param>
    /// <param name="valueProvider">A function that returns the current metric value.</param>
    /// <param name="category">The category of the metric.</param>
    /// <param name="unit">The unit of measurement (e.g., "ms", "%"). Optional.</param>
    /// <param name="description">A human-readable description. Optional.</param>
    /// <returns>The registry instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="name"/> or <paramref name="valueProvider"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when a metric with the same name already exists.</exception>
    /// <remarks>
    /// The value provider is called each time the metric is accessed. Keep it fast.
    /// </remarks>
    IOptionalMetricsRegistry RegisterMetric<T>(
        string name,
        Func<T> valueProvider,
        MetricCategory category,
        string? unit = null,
        string? description = null);

    /// <summary>
    /// Registers a metric using an existing provider.
    /// </summary>
    /// <param name="provider">The metric provider to register.</param>
    /// <returns>The registry instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="provider"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when a metric with the same name already exists.</exception>
    IOptionalMetricsRegistry RegisterMetric(IMetricProvider provider);

    /// <summary>
    /// Unregisters a metric by name.
    /// </summary>
    /// <param name="name">The name of the metric to unregister.</param>
    /// <returns>True if the metric was unregistered; false if it was not found.</returns>
    /// <remarks>
    /// After unregistration, the metric will no longer be accessible and will not consume resources.
    /// </remarks>
    bool UnregisterMetric(string name);

    /// <summary>
    /// Unregisters all metrics in the registry.
    /// </summary>
    void UnregisterAll();

    // --- Access ---

    /// <summary>
    /// Gets the current value of a metric with type safety.
    /// </summary>
    /// <typeparam name="T">The expected type of the metric value.</typeparam>
    /// <param name="name">The name of the metric.</param>
    /// <returns>The current value of the metric.</returns>
    /// <exception cref="KeyNotFoundException">Thrown when the metric is not found.</exception>
    /// <exception cref="InvalidCastException">Thrown when the metric value cannot be cast to <typeparamref name="T"/>.</exception>
    T GetValue<T>(string name);

    /// <summary>
    /// Tries to get the current value of a metric.
    /// </summary>
    /// <typeparam name="T">The expected type of the metric value.</typeparam>
    /// <param name="name">The name of the metric.</param>
    /// <param name="value">When this method returns, contains the metric value if found; otherwise, the default value.</param>
    /// <returns>True if the metric was found and the value was successfully retrieved; otherwise, false.</returns>
    bool TryGetValue<T>(string name, [MaybeNullWhen(false)] out T value);

    /// <summary>
    /// Checks whether a metric with the specified name is registered.
    /// </summary>
    /// <param name="name">The name of the metric.</param>
    /// <returns>True if the metric exists; otherwise, false.</returns>
    bool HasMetric(string name);

    /// <summary>
    /// Gets the metadata for a metric.
    /// </summary>
    /// <param name="name">The name of the metric.</param>
    /// <returns>The metadata if the metric exists; otherwise, null.</returns>
    MetricMetadata? GetMetadata(string name);

    // --- Query ---
    /// <summary>
    /// Gets all registered metric names.
    /// </summary>
    /// <returns>A collection of metric names.</returns>
    IReadOnlyCollection<string> GetMetricNames();

    /// <summary>
    /// Gets all registered metric names for a specific category.
    /// </summary>
    /// <param name="category">The category to filter by.</param>
    /// <returns>A collection of metric names in the specified category.</returns>
    IReadOnlyCollection<string> GetMetricNames(MetricCategory category);

    /// <summary>
    /// Gets all registered metrics with their metadata.
    /// </summary>
    /// <returns>A dictionary of metric names to metadata.</returns>
    IReadOnlyDictionary<string, MetricMetadata> GetAllMetadata();

    /// <summary>
    /// Gets all registered metrics with their metadata for a specific category.
    /// </summary>
    /// <param name="category">The category to filter by.</param>
    /// <returns>A dictionary of metric names to metadata.</returns>
    IReadOnlyDictionary<string, MetricMetadata> GetAllMetadata(MetricCategory category);
    #endregion
}