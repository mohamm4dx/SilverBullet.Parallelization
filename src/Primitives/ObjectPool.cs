using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// A thread-safe pool backed by <see cref="ConcurrentBag{T}"/> with optional diagnostics.
/// </summary>
/// <typeparam name="T">The type of pooled objects.</typeparam>
public sealed class ObjectPool<T> where T : class
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ObjectPool{T}"/> class.
    /// </summary>
    /// <param name="factory">A delegate invoked to create a new instance of <typeparamref name="T"/> when the pool is empty.</param>
    /// <param name="reset">An optional delegate invoked to reset the state of an object before it is returned to the pool.</param>
    /// <param name="maxPoolSize">Maximum number of objects to retain in the pool. Default is 1024. Use -1 for unlimited.</param>
    /// <param name="enableDiagnostics">Enable diagnostic tracking (rent/return counts, hit rate). Default is false for performance.</param>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="factory"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="maxPoolSize"/> is zero or less than -1.</exception>
    public ObjectPool(Func<T> factory, Action<T>? reset = null, int maxPoolSize = 1024, bool enableDiagnostics = false)
    {
        if (maxPoolSize == 0 || maxPoolSize < -1)
            throw new ArgumentOutOfRangeException(nameof(maxPoolSize), "Max pool size must be -1 (unlimited) or positive.");

        _factory = factory ?? throw new ArgumentNullException(nameof(factory));
        _reset = reset;
        _maxPoolSize = maxPoolSize;
        _enableDiagnostics = enableDiagnostics;
    }
    #endregion

    #region Fields
    private readonly ConcurrentBag<T> _items = new();
    private readonly Func<T> _factory;
    private readonly Action<T>? _reset;
    private readonly int _maxPoolSize;
    private readonly bool _enableDiagnostics;

    // Diagnostics (accessed via Interlocked for thread-safety)
    private long _rentCount;
    private long _returnCount;
    private long _createCount;
    private long _discardCount;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the approximate count of available items in the pool (not thread-safe, for diagnostics only).
    /// </summary>
    public int AvailableCount => _items.Count;

    /// <summary>
    /// Gets diagnostic statistics for this pool (only available when diagnostics are enabled).
    /// </summary>
    public ObjectPoolDiagnostics GetDiagnostics()
    {
        if (!_enableDiagnostics)
            return ObjectPoolDiagnostics.Empty;

        long rents = Interlocked.Read(ref _rentCount);
        long returns = Interlocked.Read(ref _returnCount);
        long creates = Interlocked.Read(ref _createCount);
        long discards = Interlocked.Read(ref _discardCount);

        return new ObjectPoolDiagnostics
        {
            RentCount = rents,
            ReturnCount = returns,
            CreateCount = creates,
            DiscardCount = discards,
            AvailableCount = _items.Count,
            HitRate = rents > 0 ? ((double)(rents - creates) / rents) : 0.0
        };
    }
    #endregion

    #region Methods
    /// <summary>
    /// Gets an instance from the pool or creates a new one.
    /// </summary>
    /// <returns>A pooled instance, or a new instance created by the factory when the pool is empty.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T Rent()
    {
        if (_enableDiagnostics)
            Interlocked.Increment(ref _rentCount);

        if (_items.TryTake(out var item))
            return item;

        if (_enableDiagnostics)
            Interlocked.Increment(ref _createCount);

        return _factory();
    }

    /// <summary>
    /// Resets the instance when a reset delegate was supplied, then returns it to the pool.
    /// If the pool is at capacity, the item is discarded.
    /// </summary>
    /// <param name="item">The instance to return.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="item"/> is null.</exception>
    public void Return(T item)
    {
        if (item is null)
            throw new ArgumentNullException(nameof(item));

        if (_enableDiagnostics)
            Interlocked.Increment(ref _returnCount);

        // Check capacity limit
        if (_maxPoolSize != -1 && _items.Count >= _maxPoolSize)
        {
            if (_enableDiagnostics)
                Interlocked.Increment(ref _discardCount);
            return; // Discard to prevent unbounded growth
        }

        try
        {
            _reset?.Invoke(item);
        }
        catch
        {
            // If reset fails, don't add to pool
            if (_enableDiagnostics)
                Interlocked.Increment(ref _discardCount);
            return;
        }

        _items.Add(item);
    }

    /// <summary>
    /// Clears all items from the pool.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Clear()
    {
        while (_items.TryTake(out _)) { }
    }

    /// <summary>
    /// Trims the pool to the specified target size by discarding excess items.
    /// </summary>
    /// <param name="targetSize">The desired pool size after trimming.</param>
    public void Trim(int targetSize)
    {
        if (targetSize < 0)
            throw new ArgumentOutOfRangeException(nameof(targetSize), "Target size must be non-negative.");

        while (_items.Count > targetSize && _items.TryTake(out _))
        {
            if (_enableDiagnostics)
                Interlocked.Increment(ref _discardCount);
        }
    }
    #endregion
}