using System.Collections.Concurrent;

namespace SilverBullet.Parallelization;

/// <summary>
/// A registry for dynamically injected execution metrics.
/// </summary>
public sealed class DynamicMetricsRegistry
{
    #region Fields
    private readonly ConcurrentDictionary<string, DynamicMetric> _metrics = new();
    private Action<string>? _onMetricChanged;
    #endregion

    #region Indexers
    /// <summary>
    /// Gets or creates a dynamic metric by its unique key. 
    /// Usage in WPF XAML: {Binding Metrics.Custom[PROP].Value}
    /// </summary>
    /// <param name="key">The unique identifier of the metric.</param>
    public DynamicMetric this[string key]
    {
        get
        {
            var metric = _metrics.GetOrAdd(key, _ => new());
            metric.SetChangeCallback(() => _onMetricChanged?.Invoke(key));
            return metric;
        }
    }
    #endregion

    #region Methods
    /// <summary>
    /// Sets a callback to be invoked when any metric changes.
    /// </summary>
    internal void SetChangeCallback(Action<string> callback) => _onMetricChanged = callback;

    /// <summary>
    /// Safely resets all registered dynamic metrics to zero.
    /// </summary>
    public void ResetAll()
    {
        foreach (var metric in _metrics.Values)
        {
            metric.Reset();
        }
    }
    #endregion
}