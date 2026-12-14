using System.ComponentModel;

namespace SilverBullet.Parallelization;

/// <summary>
/// Defines an observable engine state contract that supports property change notifications
/// for seamless integration with UI frameworks (WPF, Avalonia, MAUI, etc.).
/// </summary>
/// <remarks>
/// This interface extends <see cref="INotifyPropertyChanged"/> to enable data binding
/// scenarios where UI components need to react to real-time engine state updates without
/// requiring complex manual synchronization logic.
/// </remarks>
public interface IObservableEngineState : INotifyPropertyChanged
{
    #region Properties
    // --- Status ---
    /// <summary>
    /// Gets the current operational status of the parallelizer.
    /// </summary>
    /// <remarks>
    /// This property is safe to bind directly to UI status indicators.
    /// Updates are automatically raised through <see cref="INotifyPropertyChanged.PropertyChanged"/>.
    /// </remarks>
    ParallelizerStatus Status { get; }

    /// <summary>
    /// Gets the current execution condition that the engine is waiting for.
    /// </summary>
    ExecutionConditionBase? PendingCondition { get; }

    /// <summary>
    /// Gets a descriptive message about what the engine is currently waiting for.
    /// </summary>
    string WaitMessage { get; }

    // --- Concurrency ---
    /// <summary>
    /// Gets the maximum number of concurrent operations allowed.
    /// </summary>
    int MaxDegreeOfParallelism { get; }

    /// <summary>
    /// Gets the current active degree of parallelism.
    /// </summary>
    int DegreeOfParallelism { get; }
    #endregion
}