using System.ComponentModel;

namespace SilverBullet.Parallelization;

/// <summary>
/// Defines an observable metrics contract that supports property change notifications
/// for seamless integration with UI frameworks (WPF, Avalonia, MAUI, etc.).
/// </summary>
/// <remarks>
/// This interface extends <see cref="INotifyPropertyChanged"/> to enable data binding
/// scenarios where UI components need to react to real-time metric updates without
/// requiring complex manual synchronization logic.
/// </remarks>
public interface IObservableMetrics : INotifyPropertyChanged
{
    #region Properties
    // --- Progress & Status ---
    /// <summary>
    /// Gets the current progress of the execution as a normalized value between 0.0 and 1.0.
    /// </summary>
    /// <remarks>
    /// This property is safe to bind directly to UI progress bars and progress indicators.
    /// Updates are automatically raised through <see cref="INotifyPropertyChanged.PropertyChanged"/>.
    /// </remarks>
    double Progress { get; }

    /// <summary>
    /// Gets the total number of items expected to be processed.
    /// </summary>
    long TotalCount { get; }

    /// <summary>
    /// Gets the total number of items that have been processed.
    /// </summary>
    int ProcessedCount { get; }

    /// <summary>
    /// Gets the current processing speed in items per minute (CPM).
    /// </summary>
    int CPM { get; }

    // --- Time & ETA Properties ---
    /// <summary>
    /// Gets the total elapsed time since execution started.
    /// </summary>
    TimeSpan Elapsed { get; }

    /// <summary>
    /// Gets the estimated remaining time for completion.
    /// </summary>
    TimeSpan Remaining { get; }

    /// <summary>
    /// Gets the estimated time of arrival (completion timestamp).
    /// </summary>
    DateTime ETA { get; }

    // --- Retry & Skip Tracking ---
    /// <summary>
    /// Gets the total count of items that were retried after initial failure.
    /// </summary>
    int RetriedCount { get; }

    /// <summary>
    /// Gets the total number of items that have been skipped.
    /// </summary>
    long SkippedCount { get; }

    // --- Resource Usage Metrics ---
    /// <summary>
    /// Gets the current CPU usage percentage (0.0 to 100.0).
    /// </summary>
    double CpuUsage { get; }

    /// <summary>
    /// Gets the current RAM usage in Megabytes (MB).
    /// </summary>
    double MemoryUsage { get; }

    // --- Execution Timeline ---
    /// <summary>
    /// Gets the timestamp when the execution was started.
    /// </summary>
    DateTime StartTime { get; }

    /// <summary>
    /// Gets the timestamp when the execution was stopped. Null if currently running.
    /// </summary>
    DateTime? EndTime { get; }
    #endregion
}