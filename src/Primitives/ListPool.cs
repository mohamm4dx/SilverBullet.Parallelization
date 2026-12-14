using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Pools <see cref="List{T}"/> instances and clears retained lists before reuse.
/// </summary>
public static class ListPool<T>
{
    #region Constants
    private const int DefaultCapacity = 16;
    private const int MaxRetainedCapacity = 1024;
    #endregion

    #region Fields
    private static readonly ObjectPool<List<T>> _pool = new(
        factory: () => new List<T>(DefaultCapacity),
        reset: list => list.Clear()
    );
    #endregion

    #region Methods
    /// <summary>
    /// Rents a <see cref="List{T}"/> from the pool with the specified minimum capacity.
    /// The list is automatically cleared before being returned.
    /// </summary>
    /// <param name="minimumCapacity">The minimum capacity required for the list.</param>
    /// <returns>A pooled list instance with at least the specified capacity.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static List<T> Rent(int minimumCapacity = DefaultCapacity)
    {
        var list = _pool.Rent();

        // Ensure capacity is sufficient
        if (list.Capacity < minimumCapacity)
            list.Capacity = minimumCapacity;

        return list;
    }

    /// <summary>
    /// Returns a <see cref="List{T}"/> to the pool after clearing its contents.
    /// Lists with excessive capacity are discarded to prevent memory bloat.
    /// </summary>
    /// <param name="list">The list to return to the pool.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Return(List<T> list)
    {
        if (list is null)
            return;

        // Don't pool excessively large lists to prevent memory bloat
        if (list.Capacity > MaxRetainedCapacity)
            return;

        _pool.Return(list);
    }

    /// <summary>
    /// Rents a <see cref="PooledList{T}"/> that automatically returns to the pool when disposed.
    /// Use within a using statement for automatic cleanup.
    /// </summary>
    /// <param name="minimumCapacity">The minimum capacity required for the list.</param>
    /// <returns>A pooled list wrapper that implements IDisposable.</returns>
    /// <example>
    /// <code>
    /// using var list = ListPool&lt;Task&gt;.RentDisposable(32);
    /// list.Add(task1);
    /// list.Add(task2);
    /// await Task.WhenAll(list);
    /// // Automatically returned to pool on dispose
    /// </code>
    /// </example>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static PooledList<T> RentDisposable(int minimumCapacity = DefaultCapacity)
    {
        var innerList = Rent(minimumCapacity);
        return new PooledList<T>(innerList, pooledList =>
        {
            Return(pooledList.GetInnerList());
        });
    }
    #endregion
}