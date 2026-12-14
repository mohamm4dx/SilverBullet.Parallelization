using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace SilverBullet.Parallelization;

/// <summary>
/// Thread-safe registry for optional metrics with zero-overhead when unused.
/// </summary>
/// <remarks>
/// This implementation uses <see cref="ConcurrentDictionary{TKey,TValue}"/> for thread-safe access.
/// Metrics are stored as providers and values are computed on-demand.
/// </remarks>
public sealed class OptionalMetricsRegistry : IOptionalMetricsRegistry
{
    #region Fields
    private readonly ConcurrentDictionary<string, IMetricProvider> _metrics = new();
    #endregion

    #region Methods
    // --- Registration ---

    /// <inheritdoc/>
    public IOptionalMetricsRegistry RegisterMetric<T>(
        string name,
        Func<T> valueProvider,
        MetricCategory category,
        string? unit = null,
        string? description = null)
    {
        if (name == null)
            throw new ArgumentNullException(nameof(name));
        if (valueProvider == null)
            throw new ArgumentNullException(nameof(valueProvider));

        var provider = new DelegateMetricProvider<T>(name, valueProvider, category, unit, description);
        return RegisterMetric(provider);
    }

    /// <inheritdoc/>
    public IOptionalMetricsRegistry RegisterMetric(IMetricProvider provider)
    {
        if (provider == null)
            throw new ArgumentNullException(nameof(provider));

        if (!_metrics.TryAdd(provider.Name, provider))
            throw new ArgumentException($"A metric with the name '{provider.Name}' is already registered.", nameof(provider));

        return this;
    }

    /// <inheritdoc/>
    public bool UnregisterMetric(string name)
    {
        if (name == null)
            throw new ArgumentNullException(nameof(name));

        return _metrics.TryRemove(name, out _);
    }

    /// <inheritdoc/>
    public void UnregisterAll()
    {
        _metrics.Clear();
    }

    // --- Access ---

    /// <inheritdoc/>
    public T GetValue<T>(string name)
    {
        if (name == null)
            throw new ArgumentNullException(nameof(name));

        if (!_metrics.TryGetValue(name, out var provider))
            throw new KeyNotFoundException($"Metric '{name}' not found in registry.");

        try
        {
            var value = provider.GetValue();
            return (T)value;
        }
        catch (InvalidCastException)
        {
            throw new InvalidCastException($"Metric '{name}' value cannot be cast to type '{typeof(T).Name}'.");
        }
    }

    /// <inheritdoc/>
    public bool TryGetValue<T>(string name, [MaybeNullWhen(false)] out T value)
    {
        value = default!;

        if (name == null)
            return false;

        if (!_metrics.TryGetValue(name, out var provider))
            return false;

        try
        {
            var objValue = provider.GetValue();
            if (objValue is T typedValue)
            {
                value = typedValue;
                return true;
            }
            return false;
        }
        catch
        {
            return false;
        }
    }

    /// <inheritdoc/>
    public bool HasMetric(string name)
    {
        if (name == null)
            return false;

        return _metrics.ContainsKey(name);
    }

    /// <inheritdoc/>
    public MetricMetadata? GetMetadata(string name)
    {
        if (name == null)
            return null;

        if (!_metrics.TryGetValue(name, out var provider))
            return null;

        return new MetricMetadata(provider.Name, provider.Category, provider.Unit, provider.Description);
    }

    // --- Query ---

    /// <inheritdoc/>
    public IReadOnlyCollection<string> GetMetricNames()
    {
        return _metrics.Keys.ToList();
    }

    /// <inheritdoc/>
    public IReadOnlyCollection<string> GetMetricNames(MetricCategory category)
    {
        return _metrics.Values
            .Where(p => (p.Category & category) != 0)
            .Select(p => p.Name)
            .ToList();
    }

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, MetricMetadata> GetAllMetadata()
    {
        return _metrics.ToDictionary(
            kvp => kvp.Key,
            kvp => new MetricMetadata(kvp.Value.Name, kvp.Value.Category, kvp.Value.Unit, kvp.Value.Description));
    }

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, MetricMetadata> GetAllMetadata(MetricCategory category)
    {
        return _metrics.Values
            .Where(p => (p.Category & category) != 0)
            .ToDictionary(
                p => p.Name,
                p => new MetricMetadata(p.Name, p.Category, p.Unit, p.Description));
    }
    #endregion
}