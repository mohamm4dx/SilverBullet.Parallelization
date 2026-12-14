using System.Collections;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Returns the underlying list to its pool when disposed.
/// </summary>
/// <typeparam name="T">The type of elements in the list.</typeparam>
public sealed class PooledList<T> : IDisposable, IList<T>, IReadOnlyList<T>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PooledList{T}"/> class wrapping the specified pooled list instance.
    /// </summary>
    /// <param name="innerList">The reusable underlying <see cref="List{T}"/> buffer.</param>
    /// <param name="returnAction">The delegate invoked when returning this instance back to the object pool.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="innerList"/> or <paramref name="returnAction"/> is <see langword="null"/>.</exception>
    internal PooledList(List<T> innerList, Action<PooledList<T>> returnAction)
    {
        _innerList = innerList ?? throw new ArgumentNullException(nameof(innerList));
        _returnAction = returnAction ?? throw new ArgumentNullException(nameof(returnAction));
        _disposed = false;
    }
    #endregion

    #region Fields
    private List<T> _innerList;
    private readonly Action<PooledList<T>> _returnAction;
    private bool _disposed;
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the total number of elements the internal data structure can hold without resizing.
    /// </summary>
    public int Capacity
    {
        get => _innerList.Capacity;
        set => _innerList.Capacity = value;
    }

    /// <summary>
    /// Gets the number of elements contained in the list.
    /// </summary>
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _innerList.Count;
    }

    /// <summary>
    /// Gets a value indicating whether the list is read-only (always false).
    /// </summary>
    public bool IsReadOnly
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => false;
    }

    /// <summary>
    /// Gets or sets the element at the specified index.
    /// </summary>
    public T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _innerList[index];

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        set => _innerList[index] = value;
    }
    #endregion

    #region Methods
    /// <summary>
    /// Adds an item to the list.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(T item) => _innerList.Add(item);

    /// <summary>
    /// Adds a range of items to the list.
    /// </summary>
    public void AddRange(IEnumerable<T> items) => _innerList.AddRange(items);

    /// <summary>
    /// Removes all items from the list.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Clear() => _innerList.Clear();

    /// <summary>
    /// Determines whether the list contains a specific value.
    /// </summary>
    public bool Contains(T item) => _innerList.Contains(item);

    /// <summary>
    /// Copies the elements of the list to an array.
    /// </summary>
    public void CopyTo(T[] array, int arrayIndex) => _innerList.CopyTo(array, arrayIndex);

    /// <summary>
    /// Returns an enumerator that iterates through the list.
    /// </summary>
    public IEnumerator<T> GetEnumerator() => _innerList.GetEnumerator();

    /// <summary>
    /// Determines the index of a specific item in the list.
    /// </summary>
    public int IndexOf(T item) => _innerList.IndexOf(item);

    /// <summary>
    /// Inserts an item to the list at the specified index.
    /// </summary>
    public void Insert(int index, T item) => _innerList.Insert(index, item);

    /// <summary>
    /// Removes the first occurrence of a specific object from the list.
    /// </summary>
    public bool Remove(T item) => _innerList.Remove(item);

    /// <summary>
    /// Removes the item at the specified index.
    /// </summary>
    public void RemoveAt(int index) => _innerList.RemoveAt(index);

    /// <summary>
    /// Converts the pooled list to a regular array.
    /// </summary>
    public T[] ToArray() => _innerList.ToArray();

    /// <summary>
    /// Gets the internal list (use with caution - avoid storing references after disposal).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal List<T> GetInnerList() => _innerList;

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>
    /// Returns the list to the pool. Called automatically by Dispose.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;
        _returnAction(this);
    }
    #endregion
}