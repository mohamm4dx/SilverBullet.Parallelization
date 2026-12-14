namespace SilverBullet.Parallelization;

/// <summary>
/// Manages backpressure by controlling queue capacity and applying overflow strategies.
/// Tracks pressure metrics and provides automatic throttling capabilities.
/// </summary>
public sealed class BackpressureManager : IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="BackpressureManager"/> class.
    /// </summary>
    /// <param name="policy">The policy defining backpressure behavior.</param>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="policy"/> is null.</exception>
    public BackpressureManager(BackpressurePolicy policy)
    {
        _policy = policy ?? throw new ArgumentNullException(nameof(policy));
        _currentQueueSize = 0;
        _droppedItemsCount = 0;
        _throttleCount = 0;
        _semaphore = new SemaphoreSlim(policy.MaxQueueSize, policy.MaxQueueSize);
        _startTime = DateTime.UtcNow;
    }
    #endregion

    #region Fields
    private readonly BackpressurePolicy _policy;
    private readonly SemaphoreSlim _semaphore;
    private readonly DateTime _startTime;
    private int _currentQueueSize;
    private int _droppedItemsCount;
    private int _throttleCount;
    private bool _isDisposed;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the current number of items in the queue.
    /// </summary>
    public int CurrentQueueSize => Volatile.Read(ref _currentQueueSize);

    /// <summary>
    /// Gets the total number of items dropped due to backpressure.
    /// </summary>
    public int DroppedItemsCount => Volatile.Read(ref _droppedItemsCount);

    /// <summary>
    /// Gets the number of times throttling was applied.
    /// </summary>
    public int ThrottleCount => Volatile.Read(ref _throttleCount);

    /// <summary>
    /// Gets the current queue utilization as a percentage (0.0 to 1.0).
    /// </summary>
    public double QueueUtilization => (double)CurrentQueueSize / _policy.MaxQueueSize;

    /// <summary>
    /// Gets a value indicating whether the queue is currently at capacity.
    /// </summary>
    public bool IsAtCapacity => CurrentQueueSize >= _policy.MaxQueueSize;

    /// <summary>
    /// Gets the average drop rate (items per second).
    /// </summary>
    public double DropRate
    {
        get
        {
            var elapsed = (DateTime.UtcNow - _startTime).TotalSeconds;
            return elapsed > 0 ? DroppedItemsCount / elapsed : 0;
        }
    }
    #endregion

    #region Methods
    /// <summary>
    /// Attempts to acquire a slot in the queue. Behavior depends on the configured strategy.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token to observe.</param>
    /// <returns>True if a slot was acquired; false if the item was dropped (DropNewest strategy).</returns>
    /// <exception cref="RateLimitExceededException">Thrown when strategy is ThrowException and queue is full.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the manager has been disposed.</exception>
    public ValueTask<bool> TryAcquireSlotAsync(CancellationToken cancellationToken = default)
    {
        if (_isDisposed)
            throw new ObjectDisposedException(nameof(BackpressureManager));

        // Fast path: Check if we can acquire synchronously
        if (_semaphore.CurrentCount > 0 && _policy.Strategy == BackpressureStrategy.Block)
        {
            if (_semaphore.Wait(0, cancellationToken))
            {
                Interlocked.Increment(ref _currentQueueSize);

                if (CurrentQueueSize >= _policy.MaxQueueSize * 0.9)
                    Interlocked.Increment(ref _throttleCount);

                return new ValueTask<bool>(true);
            }
        }

        // Fast path for DropNewest when queue is full
        if (_policy.Strategy == BackpressureStrategy.DropNewest && _semaphore.CurrentCount == 0)
        {
            Interlocked.Increment(ref _droppedItemsCount);
            return new ValueTask<bool>(false);
        }

        // Fast path for ThrowException when queue is full
        if (_policy.Strategy == BackpressureStrategy.ThrowException && _semaphore.CurrentCount == 0)
        {
            throw new RateLimitExceededException("Queue is at capacity. Cannot enqueue new items.");
        }

        // Slow path: need async waiting
        return TryAcquireSlotAsyncCore(cancellationToken);
    }

    private async ValueTask<bool> TryAcquireSlotAsyncCore(CancellationToken cancellationToken)
    {
        switch (_policy.Strategy)
        {
            case BackpressureStrategy.Block:
                await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _currentQueueSize);

                if (CurrentQueueSize >= _policy.MaxQueueSize * 0.9)
                    Interlocked.Increment(ref _throttleCount);

                return true;

            case BackpressureStrategy.DropOldest:
                if (_semaphore.CurrentCount == 0)
                {
                    // Drop oldest by releasing and immediately re-acquiring
                    Interlocked.Increment(ref _droppedItemsCount);
                    ReleaseSlot(); // This simulates dropping the oldest
                }
                await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _currentQueueSize);
                return true;

            case BackpressureStrategy.DropNewest:
                if (_semaphore.CurrentCount == 0)
                {
                    Interlocked.Increment(ref _droppedItemsCount);
                    return false; // Drop the new item
                }
                await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _currentQueueSize);
                return true;

            case BackpressureStrategy.ThrowException:
                if (_semaphore.CurrentCount == 0)
                {
                    throw new RateLimitExceededException("Queue is at capacity. Cannot enqueue new items.");
                }
                await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _currentQueueSize);
                return true;

            default:
                throw new InvalidOperationException($"Unknown backpressure strategy: {_policy.Strategy}");
        }
    }

    /// <summary>
    /// Releases a slot in the queue, making room for a new item.
    /// </summary>
    public void ReleaseSlot()
    {
        if (_isDisposed)
            return;

        var currentSize = Interlocked.Decrement(ref _currentQueueSize);
        if (currentSize < 0)
        {
            Interlocked.Exchange(ref _currentQueueSize, 0);
            return; // Don't release semaphore if we're already at zero
        }

        try
        {
            _semaphore.Release();
        }
        catch (SemaphoreFullException)
        {
            // Semaphore is already at max capacity, ignore
        }
    }

    /// <summary>
    /// Adjusts the queue size dynamically based on current utilization.
    /// Only effective when adaptive queue sizing is enabled.
    /// </summary>
    /// <param name="targetUtilization">The target utilization percentage (0.0 to 1.0).</param>
    public void AdaptQueueSize(double targetUtilization = 0.7)
    {
        if (!_policy.EnableAdaptiveQueueSizing)
            return;

        var currentUtilization = QueueUtilization;

        if (currentUtilization > targetUtilization && _policy.MaxQueueSize < _policy.MaxAdaptiveQueueSize)
        {
            // Increase queue size
            var newSize = Math.Min((int)(_policy.MaxQueueSize * 1.5), _policy.MaxAdaptiveQueueSize);
            _policy.MaxQueueSize = newSize;
        }
        else if (currentUtilization < targetUtilization * 0.5 && _policy.MaxQueueSize > _policy.MinQueueSize)
        {
            // Decrease queue size
            var newSize = Math.Max((int)(_policy.MaxQueueSize * 0.75), _policy.MinQueueSize);
            _policy.MaxQueueSize = newSize;
        }
    }

    /// <summary>
    /// Resets all pressure metrics to zero.
    /// </summary>
    public void ResetMetrics()
    {
        Interlocked.Exchange(ref _droppedItemsCount, 0);
        Interlocked.Exchange(ref _throttleCount, 0);
    }

    /// <summary>
    /// Releases all resources used by the <see cref="BackpressureManager"/>.
    /// </summary>
    public void Dispose()
    {
        if (_isDisposed)
            return;

        _isDisposed = true;
        _semaphore.Dispose();
    }
    #endregion
}