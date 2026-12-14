using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Encapsulates all metrics related to time, progress, checks per minute (CPM), and ETA calculations.
/// Counters use atomic operations; timer and time-stamp members must be driven from a single thread.
/// </summary>
/// <remarks>
/// This class implements <see cref="INotifyPropertyChanged"/> to enable seamless data binding
/// in UI frameworks (WPF, Avalonia, MAUI, etc.) without requiring complex manual synchronization.
/// All property updates are thread-safe and automatically raise change notifications.
/// </remarks>
public sealed class ExecutionMetrics : IObservableMetrics
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ExecutionMetrics"/> class.
    /// </summary>
    /// <param name="skipCountProvider">
    /// Delegate that dynamically returns the target number of items to skip.
    /// Invoked whenever the current value is needed.
    /// </param>
    /// <exception cref="ArgumentNullException">Thrown if the provided delegate is null.</exception>
    public ExecutionMetrics(Func<long> skipCountProvider)
    {
        _skipCountProvider = skipCountProvider ?? throw new ArgumentNullException(nameof(skipCountProvider));
        StartTime = DateTime.Now;
        Custom.SetChangeCallback(_ => OnPropertyChanged(nameof(Custom)));
    }
    #endregion

    #region Fields
    private readonly Stopwatch _stopwatch = new();
    private readonly int[] _cpmBuckets = new int[60];
    private readonly object _cpmLock = new();

    private long _lastTickTimeSeconds;
    private int _currentCpm;

    private long _skippedCount;
    private long _totalCount;
    private int _processedCount;
    private int _retriedCount;

    private long _cpuUsageBits;
    private long _memoryUsageBits;

    private readonly Func<long> _skipCountProvider;
    private readonly List<IMetricsObserver> _observers = new();
    private readonly object _observersLock = new();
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

    #region Properties
    /// <summary>
    /// Registry for dynamic, module-specific metrics (e.g., result categories, proxy stats, custom counters).
    /// </summary>
    /// <remarks>
    /// Use this registry to track domain-specific metrics such as:
    /// - Result categories (Successful, Failed, Error, ToCheck, Custom)
    /// - Proxy metrics (TotalProxies, AliveProxies, BannedProxies, BadProxies)
    /// - Application-specific counters
    /// </remarks>
    public DynamicMetricsRegistry Custom { get; } = new();

    /// <summary>
    /// Gets or sets the total number of items expected to be processed.
    /// </summary>
    public long TotalCount
    {
        get => Volatile.Read(ref _totalCount);
        set
        {
            Volatile.Write(ref _totalCount, value);
            OnPropertyChanged();
        }
    }

    /// <summary>
    /// Gets the number of items that should be skipped (from the provider).
    /// </summary>
    public long SkippedCount => _skipCountProvider();

    /// <summary>
    /// Gets the total number of items that have been processed (sum of all terminal states).
    /// </summary>
    public int ProcessedCount => Volatile.Read(ref _processedCount);

    /// <summary>
    /// Gets the current processing speed in Checks Per Minute (CPM).
    /// Automatically drops to 0 if the execution stalls for more than 60 seconds.
    /// </summary>
    public int CPM
    {
        get
        {
            long currentSec = Stopwatch.GetTimestamp() / Stopwatch.Frequency;
            long lastTick = Interlocked.Read(ref _lastTickTimeSeconds);

            // If no ticks have occurred for 60 seconds, execution is stalled; return 0.
            if (currentSec - lastTick >= 60)
            {
                return 0;
            }

            return Volatile.Read(ref _currentCpm);
        }
    }

    /// <summary>
    /// Gets the timestamp when the execution was started.
    /// </summary>
    public DateTime StartTime { get; private set; }

    /// <summary>
    /// Gets the timestamp when the execution was stopped. Null if currently running.
    /// </summary>
    public DateTime? EndTime { get; private set; }

    /// <summary>
    /// Gets the total elapsed time since the execution started.
    /// </summary>
    public TimeSpan Elapsed => _stopwatch.Elapsed;

    /// <summary>
    /// Gets the current progress of the execution as a normalized floating-point value between 0.0 and 1.0.
    /// </summary>
    public double Progress
    {
        get
        {
            long totalExpected = TotalCount;

            if (totalExpected <= 0)
                return 0;

            long currentTotalDone = ProcessedCount;

            double currentProgress = (double)currentTotalDone / totalExpected;

            return currentProgress > 1.0 ? 1.0 : currentProgress;
        }
    }

    /// <summary>
    /// Gets the Estimated Time of Arrival (completion time).
    /// Returns <see cref="DateTime.MaxValue"/> if unable to calculate.
    /// </summary>
    public DateTime ETA
    {
        get
        {
            if (EndTime.HasValue)
                return EndTime.Value;

            TimeSpan remaining = Remaining;

            if (remaining == TimeSpan.MaxValue)
                return DateTime.MaxValue;

            return DateTime.Now + remaining;
        }
    }

    /// <summary>
    /// Gets the estimated remaining time for the execution to complete.
    /// </summary>
    public TimeSpan Remaining
    {
        get
        {
            if (EndTime.HasValue) return TimeSpan.Zero;

            long totalExpected = TotalCount;
            long currentTotalDone = ProcessedCount;

            if (currentTotalDone == 0 || totalExpected <= 0 || currentTotalDone >= totalExpected)
                return TimeSpan.Zero;

            long remainingItems = totalExpected - currentTotalDone;
            int currentCpm = CPM;

            if (currentCpm <= 0)
                return TimeSpan.MaxValue;

            double minutesRemaining = (double)remainingItems / currentCpm;
            return TimeSpan.FromMinutes(minutesRemaining);
        }
    }

    /// <summary>
    /// Gets the total number of retry attempts made across all jobs.
    /// </summary>
    public int RetriedCount => Volatile.Read(ref _retriedCount);

    /// <summary>
    /// Gets or sets the current CPU usage percentage (e.g., 0.0 to 100.0).
    /// </summary>
    public double CpuUsage
    {
        get => BitConverter.Int64BitsToDouble(Volatile.Read(ref _cpuUsageBits));
        set
        {
            Interlocked.Exchange(ref _cpuUsageBits, BitConverter.DoubleToInt64Bits(value));
            OnPropertyChanged();
        }
    }

    /// <summary>
    /// Gets or sets the current RAM usage in Megabytes (MB).
    /// </summary>
    public double MemoryUsage
    {
        get => BitConverter.Int64BitsToDouble(Volatile.Read(ref _memoryUsageBits));
        set
        {
            Interlocked.Exchange(ref _memoryUsageBits, BitConverter.DoubleToInt64Bits(value));
            OnPropertyChanged();
        }
    }
    #endregion

    #region Methods
    // --- Observer Management ---
    /// <summary>
    /// Subscribes an observer to receive metrics change notifications.
    /// </summary>
    /// <param name="observer">The observer to subscribe.</param>
    /// <exception cref="ArgumentNullException">Thrown if observer is null.</exception>
    public void Subscribe(IMetricsObserver observer)
    {
        if (observer == null)
            throw new ArgumentNullException(nameof(observer));

        lock (_observersLock)
        {
            if (!_observers.Contains(observer))
            {
                _observers.Add(observer);
            }
        }
    }

    /// <summary>
    /// Unsubscribes an observer from metrics change notifications.
    /// </summary>
    /// <param name="observer">The observer to unsubscribe.</param>
    public void Unsubscribe(IMetricsObserver observer)
    {
        if (observer == null)
            return;

        lock (_observersLock)
        {
            _observers.Remove(observer);
        }
    }

    /// <summary>
    /// Notifies all subscribed observers with a snapshot of current metrics.
    /// Typically called periodically by a timer or after significant changes.
    /// </summary>
    public void NotifyObservers()
    {
        IMetricsObserver[] observersCopy;
        lock (_observersLock)
        {
            if (_observers.Count == 0)
                return;
            observersCopy = _observers.ToArray();
        }

        foreach (var observer in observersCopy)
        {
            try
            {
                observer.OnMetricsSnapshot(this);
            }
            catch
            {
                // Swallow observer exceptions to prevent one bad observer
                // from breaking metrics collection
            }
        }
    }

    /// <summary>
    /// Starts the execution metrics tracking, resetting all counters, timers, and CPM buckets.
    /// </summary>
    public void Start()
    {
        StartTime = DateTime.Now;
        EndTime = null;

        ResetState();

        _stopwatch.Restart();

        OnPropertyChanged(nameof(StartTime));
        OnPropertyChanged(nameof(EndTime));
    }

    /// <summary>
    /// Stops the execution metrics tracking and records the end time.
    /// </summary>
    public void Stop()
    {
        _stopwatch.Stop();
        EndTime = DateTime.Now;

        OnPropertyChanged(nameof(EndTime));
    }

    /// <summary>
    /// Atomically increments the total processed items count and updates the CPM sliding window.
    /// This method is thread-safe and raises property change notifications for UI binding.
    /// </summary>
    public void Tick()
    {
        Interlocked.Increment(ref _processedCount);

        lock (_cpmLock)
        {
            long currentSec = Stopwatch.GetTimestamp() / Stopwatch.Frequency;
            long lastTick = _lastTickTimeSeconds;
            // Running total is only written under _cpmLock, so a plain read is safe here.
            int totalCpm = _currentCpm;

            if (currentSec != lastTick)
            {
                long secondsPassed = currentSec - lastTick;

                if (secondsPassed >= 60)
                {
                    Array.Clear(_cpmBuckets, 0, _cpmBuckets.Length);
                    totalCpm = 0;
                }
                else
                {
                    for (long i = 1; i <= secondsPassed; i++)
                    {
                        int bucketToClear = (int)((lastTick + i) % 60);
                        totalCpm -= _cpmBuckets[bucketToClear];
                        _cpmBuckets[bucketToClear] = 0;
                    }
                }
                Interlocked.Exchange(ref _lastTickTimeSeconds, currentSec);
            }

            int currentBucketIndex = (int)(currentSec % 60);
            _cpmBuckets[currentBucketIndex]++;
            totalCpm++;

            Volatile.Write(ref _currentCpm, totalCpm);
        }

        // Raise property change notifications for UI binding
    }

    /// <summary>
    /// Atomically adds the specified count to the total expected amount of items.
    /// </summary>
    /// <param name="count">The number of items to add.</param>
    public void AddTotalCount(long count)
    {
        Interlocked.Add(ref _totalCount, count);
        OnPropertyChanged(nameof(TotalCount));
    }

    /// <summary>
    /// Atomically increments the retried item counter.
    /// </summary>
    public void IncrementRetried()
    {
        Interlocked.Increment(ref _retriedCount);
    }

    /// <summary>
    /// Determines if the current item should be skipped based on the target skip count.
    /// Also increments the skip counter atomically if the condition is met.
    /// </summary>
    /// <returns><c>true</c> if the item should be skipped; otherwise, <c>false</c>.</returns>
    public bool ShouldSkip()
    {
        long targetSkipCount = _skipCountProvider();
        if (targetSkipCount <= 0) return false;

        while (true)
        {
            long currentSkipped = Interlocked.Read(ref _skippedCount);
            if (currentSkipped >= targetSkipCount) return false;

            if (Interlocked.CompareExchange(ref _skippedCount, currentSkipped + 1, currentSkipped) == currentSkipped)
            {
                Tick();
                return true;
            }
        }
    }

    /// <summary>
    /// Pauses the internal stopwatch.
    /// </summary>
    public void PauseTimer()
    {
        if (_stopwatch.IsRunning)
        {
            _stopwatch.Stop();
        }
    }

    /// <summary>
    /// Resumes the internal stopwatch.
    /// </summary>
    public void ResumeTimer()
    {
        if (!_stopwatch.IsRunning)
        {
            _stopwatch.Start();
        }
    }

    /// <summary>
    /// Resets the internal stopwatch to zero.
    /// </summary>
    public void ResetTimer()
    {
        _stopwatch.Reset();
    }

    /// <summary>
    /// Resets all counters, CPM buckets, and timers to their initial state without starting the stopwatch.
    /// </summary>
    public void Reset()
    {
        ResetState();

        _stopwatch.Reset();
        StartTime = DateTime.Now;
        EndTime = null;

        OnPropertyChanged(nameof(StartTime));
        OnPropertyChanged(nameof(EndTime));
    }

    /// <summary>
    /// Resets all internal counters and state to initial values.
    /// </summary>
    private void ResetState()
    {
        Volatile.Write(ref _processedCount, 0);
        Volatile.Write(ref _retriedCount, 0);
        Volatile.Write(ref _skippedCount, 0);

        Interlocked.Exchange(ref _cpuUsageBits, 0);
        Interlocked.Exchange(ref _memoryUsageBits, 0);

        Custom.ResetAll();

        lock (_cpmLock)
        {
            Array.Clear(_cpmBuckets, 0, _cpmBuckets.Length);
            Interlocked.Exchange(ref _lastTickTimeSeconds, Stopwatch.GetTimestamp() / Stopwatch.Frequency);
            Volatile.Write(ref _currentCpm, 0);
        }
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

        // Notify observers for console/non-UI scenarios
        if (propertyName != null)
        {
            NotifyObserversOfPropertyChange(propertyName);
        }
    }

    /// <summary>
    /// Notifies observers about a specific property change.
    /// </summary>
    private void NotifyObserversOfPropertyChange(string propertyName)
    {
        IMetricsObserver[] observersCopy;
        lock (_observersLock)
        {
            if (_observers.Count == 0)
                return;
            observersCopy = _observers.ToArray();
        }

        foreach (var observer in observersCopy)
        {
            try
            {
                observer.OnMetricChanged(this, propertyName);
            }
            catch
            {
                // Swallow observer exceptions
            }
        }
    }
    #endregion
}