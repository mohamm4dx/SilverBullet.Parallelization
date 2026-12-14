using System.Collections.Concurrent;

namespace SilverBullet.Parallelization;

/// <summary>
/// A high-performance event batching mechanism that buffers events and delivers them in batches
/// to reduce allocation overhead and invocation frequency in high-throughput scenarios.
/// Thread-safe and lock-free for Add operations.
/// </summary>
/// <typeparam name="T">The type of event data to batch.</typeparam>
public sealed class EventBatcher<T> : IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="EventBatcher{T}"/> class.
    /// </summary>
    /// <param name="batchHandler">The callback invoked when a batch is ready to be processed.</param>
    /// <param name="maxBatchSize">Maximum number of events per batch. When reached, batch is immediately flushed.</param>
    /// <param name="flushInterval">Time interval for automatic flushing of pending events.</param>
    /// <param name="flushOnDispose">If true, pending events are flushed when Dispose is called.</param>
    public EventBatcher(
        Action<IReadOnlyList<T>> batchHandler,
        int maxBatchSize = 100,
        TimeSpan flushInterval = default,
        bool flushOnDispose = true)
    {
        if (batchHandler is null)
            throw new ArgumentNullException(nameof(batchHandler));
        if (maxBatchSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxBatchSize), "Max batch size must be greater than zero.");

        _batchHandler = batchHandler;
        _maxBatchSize = maxBatchSize;
        _flushInterval = flushInterval == default ? TimeSpan.FromMilliseconds(50) : flushInterval;
        _flushOnDispose = flushOnDispose;

        // Start periodic flush timer
        _flushTimer = new Timer(
            callback: _ => Flush(),
            state: null,
            dueTime: _flushInterval,
            period: _flushInterval);
    }
    #endregion

    #region Fields
    private readonly Action<IReadOnlyList<T>> _batchHandler;
    private readonly int _maxBatchSize;
    private readonly TimeSpan _flushInterval;
    private readonly bool _flushOnDispose;
    private readonly ConcurrentQueue<T> _queue = new();
    private readonly Timer _flushTimer;
    private int _queuedCount;
    private bool _disposed;
    #endregion

    #region Methods
    /// <summary>
    /// Adds an event to the batch. This operation is lock-free and thread-safe.
    /// If the batch size reaches <see cref="_maxBatchSize"/>, the batch is immediately flushed.
    /// </summary>
    /// <param name="item">The event data to batch.</param>
    public void Add(T item)
    {
        if (_disposed)
            return;

        _queue.Enqueue(item);

        // Lock-free increment and check
        var count = Interlocked.Increment(ref _queuedCount);

        if (count >= _maxBatchSize)
        {
            Flush();
        }
    }

    /// <summary>
    /// Immediately flushes all pending events in the queue by invoking the batch handler.
    /// This method is thread-safe and can be called concurrently.
    /// </summary>
    public void Flush()
    {
        if (_disposed)
            return;

        FlushInternal();
    }

    /// <summary>
    /// Internal flush implementation that bypasses the disposed check.
    /// Used during disposal to ensure final flush occurs.
    /// </summary>
    private void FlushInternal()
    {
        // Atomically swap the count to zero to claim responsibility for flushing
        var count = Interlocked.Exchange(ref _queuedCount, 0);

        if (count <= 0)
            return; // Nothing to flush

        // Dequeue all items (up to the claimed count)
        var batch = new List<T>(Math.Min(count, _maxBatchSize * 2)); // Allow some overflow

        for (int i = 0; i < count; i++)
        {
            if (_queue.TryDequeue(out var item))
            {
                batch.Add(item);
            }
            else
            {
                break; // Queue exhausted (race with other thread)
            }
        }

        if (batch.Count > 0)
        {
            try
            {
                _batchHandler(batch);
            }
            catch
            {
                // Swallow exceptions from user code to prevent timer thread crashes
                // Consider logging in production scenarios
            }
        }
    }

    /// <summary>
    /// Disposes the event batcher, stopping the flush timer and optionally flushing remaining events.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
            return;

        // Stop the timer first
        _flushTimer?.Dispose();

        // Flush any remaining events if configured (before marking disposed)
        if (_flushOnDispose)
        {
            FlushInternal();
        }

        _disposed = true;
    }
    #endregion
}