namespace SilverBullet.Parallelization;

/// <summary>
/// Defines a contract for observing metrics changes in real-time.
/// Provides a lightweight alternative to INotifyPropertyChanged for console applications
/// and scenarios where UI framework integration is not required.
/// </summary>
/// <remarks>
/// This interface enables subscription-based metrics monitoring without coupling to WPF/WinForms.
/// Implementations can display updates to console, write to log files, send to monitoring systems, etc.
/// </remarks>
public interface IMetricsObserver
{
    #region Methods
    /// <summary>
    /// Called when any metric property changes.
    /// </summary>
    /// <param name="metrics">The metrics instance that changed.</param>
    /// <param name="propertyName">The name of the property that changed.</param>
    void OnMetricChanged(IObservableMetrics metrics, string propertyName);

    /// <summary>
    /// Called periodically with a snapshot of all current metrics.
    /// Useful for dashboards that display all values at once.
    /// </summary>
    /// <param name="metrics">The current metrics snapshot.</param>
    void OnMetricsSnapshot(IObservableMetrics metrics);
    #endregion
}