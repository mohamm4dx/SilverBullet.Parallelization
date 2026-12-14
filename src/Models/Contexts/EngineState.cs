using System.ComponentModel;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Manages the operational state, concurrency limits (DOP), and synchronization primitives of the parallelizer.
/// </summary>
/// <remarks>
/// This class implements <see cref="INotifyPropertyChanged"/> to enable seamless data binding
/// in UI frameworks (WPF, Avalonia, MAUI, etc.) without requiring complex manual synchronization.
/// All property updates are thread-safe and automatically raise change notifications.
/// </remarks>
public sealed class EngineState : IObservableEngineState, IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="EngineState"/> class.
    /// </summary>
    public EngineState()
    {
    }
    #endregion

    #region Fields
    private readonly object _statusLock = new();
    private ParallelizerStatus _status = ParallelizerStatus.Idle;
    private ExecutionConditionBase? _pendingCondition;
    private int _maxDegreeOfParallelism;
    private int _degreeOfParallelism;
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the current status and triggers the status changed event.
    /// </summary>
    public ParallelizerStatus Status
    {
        get
        {
            lock (_statusLock)
            {
                return _status;
            }
        }
        set
        {
            bool changed = false;
            lock (_statusLock)
            {
                if (_status != value)
                {
                    _status = value;
                    changed = true;
                }
            }

            if (changed)
            {
                OnPropertyChanged();
            }
        }
    }

    /// <summary>
    /// The current execution condition that the engine is waiting for.
    /// </summary>
    public ExecutionConditionBase? PendingCondition
    {
        get => Volatile.Read(ref _pendingCondition);
        set
        {
            ExecutionConditionBase? oldValue = Interlocked.Exchange(ref _pendingCondition, value);

            if (!ReferenceEquals(oldValue, value))
            {
                OnPropertyChanged();
                OnPropertyChanged(nameof(WaitMessage));
            }
        }
    }

    /// <summary>
    /// Gets a descriptive message about what the engine is currently waiting for.
    /// </summary>
    public string WaitMessage => PendingCondition?.Description ?? "No pending conditions.";

    /// <summary>
    /// Gets the maximum number of concurrent operations allowed.
    /// </summary>
    public int MaxDegreeOfParallelism
    {
        get => Volatile.Read(ref _maxDegreeOfParallelism);
        internal set
        {
            int oldValue = Interlocked.Exchange(ref _maxDegreeOfParallelism, value);

            if (oldValue != value)
            {
                OnPropertyChanged();
            }
        }
    }

    /// <summary>
    /// Gets the current active degree of parallelism.
    /// </summary>
    public int DegreeOfParallelism
    {
        get => Volatile.Read(ref _degreeOfParallelism);
        internal set
        {
            int oldValue = Interlocked.Exchange(ref _degreeOfParallelism, value);

            if (oldValue != value)
            {
                OnPropertyChanged();
            }
        }
    }

    /// <summary>
    /// Saved Degree Of Parallelism when paused, used for restoring state upon resume.
    /// </summary>
    internal int SavedDOP { get; set; }

    /// <summary>
    /// Indicates if a decrease in DOP has been requested dynamically.
    /// </summary>
    internal bool DopDecreaseRequested { get; set; }

    /// <summary>
    /// Semaphore used to manage dynamic concurrency.
    /// </summary>
    internal SemaphoreSlim? Semaphore { get; set; }

    /// <summary>
    /// TaskCompletionSource used to handle pause and resume synchronization.
    /// </summary>
    internal volatile TaskCompletionSource<bool>? PauseTcs;
    #endregion

    #region Events
    /// <summary>
    /// Occurs when a property value changes.
    /// </summary>
    /// <remarks>
    /// This event is raised on the thread that modified the property.
    /// UI frameworks automatically marshal notifications to the UI thread when data-bound.
    /// </remarks>
    public event PropertyChangedEventHandler? PropertyChanged;
    #endregion

    #region Methods
    /// <inheritdoc/>
    public void Dispose()
    {
        Semaphore?.Dispose();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Raises property change notifications for the specified property.
    /// </summary>
    /// <param name="propertyName">The name of the property that changed.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void OnPropertyChanged([CallerMemberName] string? propertyName = null)
    {
        PropertyChangedEventHandler? handler = PropertyChanged;
        if (handler != null && propertyName != null)
        {
            handler.Invoke(this, new PropertyChangedEventArgs(propertyName));
        }
    }
    #endregion
}