using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// A highly optimized, manageable worker that supports asynchronous execution,
/// pausing, resuming, thread priority management, forceful abortion, execution time tracking, and condition-based actions.
/// </summary>
public sealed class ThreadManagedWorker : IParallelizerLifecycle, IParallelizerLifecycleAsync, IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ThreadManagedWorker"/> class.
    /// </summary>
    public ThreadManagedWorker()
    {
    }
    #endregion

    #region Fields
    /// <summary>
    /// The underlying task executing the work.
    /// </summary>
    private Task? _task;

    /// <summary>
    /// The cancellation token source for the main work execution.
    /// </summary>
    private CancellationTokenSource? _cts;

    /// <summary>
    /// Reference to the worker thread for priority and interrupt management.
    /// </summary>
    private Thread? _workerThread;

    /// <summary>
    /// Current operational status.
    /// </summary>
    private ParallelizerStatus _status;

    /// <summary>
    /// Stopwatch for tracking elapsed time.
    /// </summary>
    private Stopwatch? _stopwatch;

    /// <summary>
    /// Manages the cancellation of a startup or action condition wait (used primarily for SkipWait).
    /// </summary>
    private CancellationTokenSource? _conditionCts;

    /// <summary>
    /// Used to track the completion of asynchronous operations.
    /// </summary>
    private TaskCompletionSource<bool>? _completionTcs;

    /// <summary>
    /// Synchronization primitive used to implement pausing and resuming capabilities.
    /// Initialized on the first pause request.
    /// </summary>
    private ManualResetEventSlim? _pauseEvent;

    /// <summary>
    /// Tracks the last reported progress percentage.
    /// </summary>
    private int _lastReportedProgress;

    /// <summary>
    /// Tracks the last reported progress user state.
    /// </summary>
    private object? _lastProgressUserState;

    /// <summary>
    /// Optional metrics registry for extensibility (lazy-initialized).
    /// </summary>
    private OptionalMetricsRegistry? _optionalMetrics;

    /// <summary>
    /// Gets a value indicating whether the worker is currently executing work.
    /// </summary>
    public bool IsBusy => _task != null && !_task.IsCompleted;

    /// <summary>
    /// Gets the current operational status of the worker.
    /// </summary>
    public ParallelizerStatus Status
    {
        get => _status;
        private set
        {
            if (_status != value)
            {
                _status = value;
                StatusChanged?.Invoke(this, _status);
            }
        }
    }

    /// <summary>
    /// Gets or sets the unique identifier for this worker.
    /// </summary>
    public long Id { get; set; }

    /// <summary>
    /// Gets or sets the priority of the thread executing the worker's tasks.
    /// Defaults to <see cref="ThreadPriority.Normal"/>.
    /// </summary>
    public ThreadPriority Priority { get; set; } = ThreadPriority.Normal;

    /// <summary>
    /// Gets the UTC date and time when the worker started execution.
    /// Returns null if the worker has not started.
    /// </summary>
    public DateTime? StartTime { get; private set; }

    /// <summary>
    /// Gets the total elapsed time since the worker started its operation.
    /// </summary>
    public TimeSpan Elapsed => _stopwatch?.Elapsed ?? TimeSpan.Zero;

    /// <summary>
    /// Gets the last reported progress percentage (0-100).
    /// Returns 0 if no progress has been reported.
    /// </summary>
    public int LastReportedProgress => _lastReportedProgress;

    /// <summary>
    /// Gets the last reported progress user state object.
    /// Returns null if no progress with user state has been reported.
    /// </summary>
    public object? LastProgressUserState => _lastProgressUserState;

    /// <summary>
    /// Gets the optional metrics registry for custom metrics tracking.
    /// Initialized on first access.
    /// </summary>
    public OptionalMetricsRegistry OptionalMetrics => _optionalMetrics ??= new OptionalMetricsRegistry();
    #endregion

    #region Events
    /// <summary>
    /// Occurs when <see cref="Start(ExecutionConditionBase?)"/> or <see cref="StartAsync(ExecutionConditionBase?)"/> is called.
    /// This is where you define the work to be executed.
    /// </summary>
    public event DoWorkEventHandler? DoWork;

    /// <summary>
    /// Occurs when the background operation has completed, has been canceled, or has raised an exception.
    /// </summary>
    public event RunWorkerCompletedEventHandler? RunWorkerCompleted;

    /// <summary>
    /// Occurs when <see cref="ReportProgress(int)"/> or <see cref="ReportProgress(int, object?)"/> is called.
    /// </summary>
    public event ProgressChangedEventHandler? ProgressChanged;

    /// <summary>
    /// Occurs when the operational status of the worker changes.
    /// </summary>
    public event EventHandler<ParallelizerStatus>? StatusChanged;
    #endregion

    #region Methods
    // --- Sync Lifecycle ---

    /// <inheritdoc/>
    public void Start(ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() => StartInternal(null), condition);

    /// <summary>
    /// Starts the execution lifecycle with a specific argument.
    /// </summary>
    /// <param name="argument">A parameter for use by the background operation to be executed.</param>
    /// <param name="condition">An optional condition that must be verified before starting.</param>
    public void Start(object argument, ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() => StartInternal(argument), condition);

    /// <summary>
    /// Internal method to start the worker with an optional argument.
    /// </summary>
    private void StartInternal(object? argument)
    {
        if (IsBusy)
            return;

        _cts = CancellationTokenSourcePool.Rent();
        Status = ParallelizerStatus.Running;

        _task = Task.Run(() => ExecuteWork(argument), _cts.Token);
    }

    /// <summary>
    /// Executes the work on a background thread.
    /// </summary>
    private void ExecuteWork(object? argument)
    {
        _workerThread = Thread.CurrentThread;
        _workerThread.Priority = Priority;
        StartTime = DateTime.UtcNow;
        _stopwatch = Stopwatch.StartNew();

        DoWorkEventArgs? workArgs = null;
        Exception? error = null;
        bool cancelled = false;

        try
        {
            workArgs = new DoWorkEventArgs(argument);
            DoWork?.Invoke(this, workArgs);
            cancelled = workArgs.Cancel;
        }
        catch (ThreadInterruptedException)
        {
            cancelled = true;
        }
        catch (OperationCanceledException)
        {
            cancelled = true;
        }
        catch (Exception ex)
        {
            error = ex;
        }
        finally
        {
            _workerThread = null;
            StartTime = null;
            _stopwatch?.Stop();
            _pauseEvent?.Set(); // Reset pause state if paused

            // Raise completion event
            var completedArgs = new RunWorkerCompletedEventArgs(
                workArgs?.Result, error, cancelled);
            RunWorkerCompleted?.Invoke(this, completedArgs);

            // Complete async task if waiting
            if (error != null)
                _completionTcs?.TrySetException(error);
            else if (cancelled)
                _completionTcs?.TrySetCanceled();
            else
                _completionTcs?.TrySetResult(true);

            Status = cancelled ? ParallelizerStatus.Canceled :
                     error != null ? ParallelizerStatus.Faulted :
                     ParallelizerStatus.Completed;
        }
    }

    /// <inheritdoc/>
    public void Pause(ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() =>
        {
            if (Status != ParallelizerStatus.Paused)
            {
                // Lazy initialization - only allocate if Pause() is actually used
                if (_pauseEvent == null)
                    _pauseEvent = new ManualResetEventSlim(true);

                _pauseEvent.Reset();
                Status = ParallelizerStatus.Paused;
            }
        }, condition);

    /// <inheritdoc/>
    public void Resume(ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() =>
        {
            if (Status == ParallelizerStatus.Paused && _pauseEvent != null)
            {
                _pauseEvent.Set();
                Status = ParallelizerStatus.Running;
            }
        }, condition);

    /// <summary>
    /// Blocks the calling thread until the worker is resumed, if it is currently paused.
    /// </summary>
    /// <remarks>
    /// This method should be called from within the DoWork event handler to support pause/resume.
    /// If the worker is not paused or Pause() has never been called, this method returns immediately.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WaitIfPaused() => _pauseEvent?.Wait(_cts?.Token ?? CancellationToken.None);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void SkipWait()
    {
        if (Status == ParallelizerStatus.Scheduled)
        {
            _conditionCts?.Cancel();
        }
    }

    /// <summary>
    /// Reports progress to any registered <see cref="ProgressChanged"/> event handlers.
    /// </summary>
    /// <param name="percentProgress">The percentage of work completed (0-100).</param>
    public void ReportProgress(int percentProgress)
    {
        _lastReportedProgress = percentProgress;
        _lastProgressUserState = null;
        ProgressChanged?.Invoke(this, new ProgressChangedEventArgs(percentProgress, null));
    }

    /// <summary>
    /// Reports progress to any registered <see cref="ProgressChanged"/> event handlers.
    /// </summary>
    /// <param name="percentProgress">The percentage of work completed (0-100).</param>
    /// <param name="userState">A unique user state object.</param>
    public void ReportProgress(int percentProgress, object? userState)
    {
        _lastReportedProgress = percentProgress;
        _lastProgressUserState = userState;
        ProgressChanged?.Invoke(this, new ProgressChangedEventArgs(percentProgress, userState));
    }

    /// <inheritdoc/>
    public void Stop(ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() =>
        {
            _cts?.Cancel();
            Abort();
        }, condition);

    /// <inheritdoc/>
    public void Abort(ExecutionConditionBase? condition = null) =>
        ExecuteWithCondition(() =>
        {
            if (_workerThread != null)
            {
                _pauseEvent?.Set();
                _workerThread.Interrupt();
                _workerThread = null;
            }
        }, condition);

    // --- Async Lifecycle ---

    /// <inheritdoc/>
    public async Task StartAsync(ExecutionConditionBase? condition = null)
    {
        await ExecuteWithConditionAsync(null, condition).ConfigureAwait(false);

        if (!IsBusy)
        {
            _completionTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            StartInternal(null);
        }

        if (_completionTcs != null)
            await _completionTcs.Task.ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously starts the execution lifecycle with a specific argument.
    /// </summary>
    /// <param name="argument">A parameter for use by the background operation to be executed.</param>
    /// <param name="condition">An optional condition that must be verified before starting.</param>
    /// <returns>A task representing the asynchronous start operation.</returns>
    public async Task StartAsync(object argument, ExecutionConditionBase? condition = null)
    {
        await ExecuteWithConditionAsync(null, condition).ConfigureAwait(false);

        if (!IsBusy)
        {
            _completionTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            StartInternal(argument);
        }

        if (_completionTcs != null)
            await _completionTcs.Task.ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task PauseAsync(ExecutionConditionBase? condition = null) =>
        await ExecuteWithConditionAsync(() =>
        {
            if (Status != ParallelizerStatus.Paused)
            {
                // Lazy initialization
                if (_pauseEvent == null)
                    _pauseEvent = new ManualResetEventSlim(true);

                _pauseEvent.Reset();
                Status = ParallelizerStatus.Paused;
            }
        }, condition).ConfigureAwait(false);

    /// <inheritdoc/>
    public async Task ResumeAsync(ExecutionConditionBase? condition = null) =>
        await ExecuteWithConditionAsync(() =>
        {
            if (Status == ParallelizerStatus.Paused && _pauseEvent != null)
            {
                _pauseEvent.Set();
                Status = ParallelizerStatus.Running;
            }
        }, condition).ConfigureAwait(false);

    /// <inheritdoc/>
    public async Task StopAsync(ExecutionConditionBase? condition = null)
    {
        await ExecuteWithConditionAsync(() =>
        {
            _cts?.Cancel();
            Abort();
        }, condition).ConfigureAwait(false);

        if (_completionTcs != null && !_completionTcs.Task.IsCompleted)
            await _completionTcs.Task.ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task AbortAsync(ExecutionConditionBase? condition = null)
    {
        await ExecuteWithConditionAsync(() =>
        {
            if (_workerThread != null)
            {
                _pauseEvent?.Set();
                _workerThread.Interrupt();
                _workerThread = null;
            }
        }, condition).ConfigureAwait(false);

        if (_completionTcs != null && !_completionTcs.Task.IsCompleted)
            await _completionTcs.Task.ConfigureAwait(false);
    }

    // --- Condition Helpers ---

    /// <summary>
    /// Executes a synchronous action, optionally awaiting an execution condition in a background task prior to execution.
    /// </summary>
    /// <param name="action">The action to execute.</param>
    /// <param name="condition">The condition that must be verified before execution.</param>
    /// <remarks>
    /// Fast path: If condition is null, action executes immediately without additional Task allocation.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ExecuteWithCondition(Action action, ExecutionConditionBase? condition)
    {
        if (condition == null)
        {
            // Fast path - no condition, execute immediately
            action();
            return;
        }

        // Slow path - with condition
        Status = ParallelizerStatus.Scheduled;
        if (_conditionCts != null)
            CancellationTokenSourcePool.Return(_conditionCts);
        _conditionCts = CancellationTokenSourcePool.Rent();

        Task.Run(async () =>
        {
            try
            {
                var context = new DefaultExecutionContext(_conditionCts.Token);
                await condition.WaitUntilVerifiedAsync(context).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { /* Skipped via SkipWait */ }

            action();
        });
    }

    /// <summary>
    /// Executes an asynchronous action evaluation, awaiting an execution condition prior to invocation.
    /// </summary>
    /// <param name="action">The action to invoke after the condition is met.</param>
    /// <param name="condition">The condition that must be verified before execution.</param>
    /// <returns>A task representing the condition evaluation and subsequent action execution.</returns>
    /// <remarks>
    /// Fast path: If condition is null, action executes immediately without additional await overhead.
    /// </remarks>
    private async Task ExecuteWithConditionAsync(Action? action, ExecutionConditionBase? condition)
    {
        if (condition == null)
        {
            // Fast path - no condition
            action?.Invoke();
            return;
        }

        // Slow path - with condition
        Status = ParallelizerStatus.Scheduled;
        if (_conditionCts != null)
            CancellationTokenSourcePool.Return(_conditionCts);
        _conditionCts = CancellationTokenSourcePool.Rent();

        try
        {
            var context = new DefaultExecutionContext(_conditionCts.Token);
            await condition.WaitUntilVerifiedAsync(context).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { /* Skipped via SkipWait */ }

        action?.Invoke();
    }

    // --- IDisposable ---

    /// <summary>
    /// Releases all resources used by the <see cref="ThreadManagedWorker"/>.
    /// </summary>
    public void Dispose()
    {
        if (_conditionCts != null)
        {
            CancellationTokenSourcePool.Return(_conditionCts);
            _conditionCts = null;
        }

        _pauseEvent?.Dispose();
        _pauseEvent = null;

        _cts?.Dispose();
        _cts = null;
    }
    #endregion
}