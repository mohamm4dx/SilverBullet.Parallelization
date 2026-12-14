using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Thread-safe priority queue implementation with support for dynamic priority updates,
/// enqueue ordering preservation, and wait-time tracking for starvation prevention.
/// Items with higher priority values are dequeued first.
/// </summary>
/// <typeparam name="T">The type of elements in the queue, restricted to non-nullable types.</typeparam>
public sealed class PriorityQueue<T> where T : notnull
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityQueue{T}"/> class
    /// ordered in descending priority.
    /// </summary>
    public PriorityQueue()
    {
        _queues = new SortedDictionary<int, Queue<PriorityItem>>(Comparer<int>.Create(static (a, b) => b.CompareTo(a)));
        _itemLookup = new Dictionary<T, PriorityItem>();
        _lock = new object();
        _enqueueCounter = 0;
    }
    #endregion

    #region Fields
    private readonly SortedDictionary<int, Queue<PriorityItem>> _queues;
    private readonly Dictionary<T, PriorityItem> _itemLookup;
    private readonly object _lock;
    private long _enqueueCounter;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the total number of items currently stored across all priority levels in the queue.
    /// </summary>
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            lock (_lock)
            {
                return _itemLookup.Count;
            }
        }
    }

    /// <summary>
    /// Gets a value indicating whether the queue contains no elements.
    /// </summary>
    public bool IsEmpty
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            lock (_lock)
            {
                return _itemLookup.Count == 0;
            }
        }
    }
    #endregion

    #region Methods
    // --- Core Operations ---

    /// <summary>
    /// Enqueues an item with the specified priority level.
    /// </summary>
    /// <param name="item">The item to enqueue.</param>
    /// <param name="priority">The priority of the item where higher values represent higher precedence.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="item"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when the item already exists in the queue.</exception>
    public void Enqueue(T item, int priority)
    {
        if (item is null)
            throw new ArgumentNullException(nameof(item));

        lock (_lock)
        {
            if (_itemLookup.ContainsKey(item))
                throw new InvalidOperationException($"The item '{item}' already exists in the priority queue.");

            var priorityItem = new PriorityItem(item, priority, DateTime.UtcNow, _enqueueCounter++);

            if (!_queues.TryGetValue(priority, out var queue))
            {
                queue = new Queue<PriorityItem>();
                _queues[priority] = queue;
            }

            queue.Enqueue(priorityItem);
            _itemLookup[item] = priorityItem;
        }
    }

    /// <summary>
    /// Attempts to remove and return the item with the highest priority.
    /// </summary>
    /// <param name="item">When this method returns, contains the dequeued item if successful; otherwise, the default value.</param>
    /// <returns><see langword="true"/> if an item was successfully removed; otherwise, <see langword="false"/>.</returns>
    public bool TryDequeue([NotNullWhen(true)] out T? item)
    {
        lock (_lock)
        {
            foreach (var kvp in _queues)
            {
                var queue = kvp.Value;
                if (queue.Count > 0)
                {
                    var priorityItem = queue.Dequeue();
                    _itemLookup.Remove(priorityItem.Item);

                    if (queue.Count == 0)
                    {
                        _queues.Remove(kvp.Key);
                    }

                    item = priorityItem.Item;
                    return true;
                }
            }

            item = default;
            return false;
        }
    }

    /// <summary>
    /// Attempts to return the item with the highest priority without removing it from the queue.
    /// </summary>
    /// <param name="item">When this method returns, contains the peeked item if successful; otherwise, the default value.</param>
    /// <returns><see langword="true"/> if an item was retrieved; otherwise, <see langword="false"/>.</returns>
    public bool TryPeek([NotNullWhen(true)] out T? item)
    {
        lock (_lock)
        {
            foreach (var kvp in _queues)
            {
                var queue = kvp.Value;
                if (queue.Count > 0)
                {
                    item = queue.Peek().Item;
                    return true;
                }
            }

            item = default;
            return false;
        }
    }

    /// <summary>
    /// Removes all items and resets internal sequence counters in the queue.
    /// </summary>
    public void Clear()
    {
        lock (_lock)
        {
            _queues.Clear();
            _itemLookup.Clear();
            _enqueueCounter = 0;
        }
    }

    // --- Priority & Metadata Management ---

    /// <summary>
    /// Updates the priority of an existing item and moves it to the appropriate priority bucket.
    /// </summary>
    /// <param name="item">The item whose priority needs to be modified.</param>
    /// <param name="newPriority">The new priority value to assign.</param>
    /// <returns><see langword="true"/> if the item was found and updated; otherwise, <see langword="false"/>.</returns>
    public bool UpdatePriority(T item, int newPriority)
    {
        if (item is null)
        {
            return false;
        }

        lock (_lock)
        {
            if (!_itemLookup.TryGetValue(item, out var priorityItem))
            {
                return false;
            }

            var oldPriority = priorityItem.Priority;
            if (oldPriority == newPriority)
            {
                return true;
            }

            // Remove from existing bucket
            if (_queues.TryGetValue(oldPriority, out var oldQueue))
            {
                RemoveFromQueue(oldQueue, item);

                if (oldQueue.Count == 0)
                {
                    _queues.Remove(oldPriority);
                }
            }

            // Reposition to new bucket
            priorityItem.Priority = newPriority;

            if (!_queues.TryGetValue(newPriority, out var newQueue))
            {
                newQueue = new Queue<PriorityItem>();
                _queues[newPriority] = newQueue;
            }

            newQueue.Enqueue(priorityItem);
            return true;
        }
    }

    /// <summary>
    /// Attempts to retrieve the current priority assigned to the specified item.
    /// </summary>
    /// <param name="item">The item to inspect.</param>
    /// <param name="priority">When this method returns, contains the current priority if found; otherwise, 0.</param>
    /// <returns><see langword="true"/> if the item exists in the queue; otherwise, <see langword="false"/>.</returns>
    public bool TryGetPriority(T item, out int priority)
    {
        if (item is null)
        {
            priority = default;
            return false;
        }

        lock (_lock)
        {
            if (_itemLookup.TryGetValue(item, out var priorityItem))
            {
                priority = priorityItem.Priority;
                return true;
            }

            priority = default;
            return false;
        }
    }

    /// <summary>
    /// Attempts to retrieve the exact UTC enqueue time for the specified item.
    /// </summary>
    /// <param name="item">The item to inspect.</param>
    /// <param name="enqueueTime">When this method returns, contains the UTC timestamp if found; otherwise, default.</param>
    /// <returns><see langword="true"/> if the item exists in the queue; otherwise, <see langword="false"/>.</returns>
    public bool TryGetEnqueueTime(T item, out DateTime enqueueTime)
    {
        if (item is null)
        {
            enqueueTime = default;
            return false;
        }

        lock (_lock)
        {
            if (_itemLookup.TryGetValue(item, out var priorityItem))
            {
                enqueueTime = priorityItem.EnqueueTime;
                return true;
            }

            enqueueTime = default;
            return false;
        }
    }

    // --- Inspection & Query ---

    /// <summary>
    /// Determines whether an item is currently tracked inside the priority queue.
    /// </summary>
    /// <param name="item">The item to locate.</param>
    /// <returns><see langword="true"/> if the item exists; otherwise, <see langword="false"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Contains(T item)
    {
        if (item is null)
        {
            return false;
        }

        lock (_lock)
        {
            return _itemLookup.ContainsKey(item);
        }
    }

    /// <summary>
    /// Retrieves a snapshot list of all items whose wait time in the queue exceeds the specified duration threshold.
    /// Used for dynamic starvation mitigation and priority boosting.
    /// </summary>
    /// <param name="threshold">The maximum acceptable waiting duration before an item is considered starving.</param>
    /// <returns>A list of tuples containing the starving item, its current priority, and the total elapsed wait time.</returns>
    public List<(T Item, int Priority, TimeSpan WaitTime)> GetStarvingItems(TimeSpan threshold)
    {
        var now = DateTime.UtcNow;
        var result = new List<(T Item, int Priority, TimeSpan WaitTime)>();

        lock (_lock)
        {
            foreach (var priorityItem in _itemLookup.Values)
            {
                var waitTime = now - priorityItem.EnqueueTime;
                if (waitTime > threshold)
                {
                    result.Add((priorityItem.Item, priorityItem.Priority, waitTime));
                }
            }
        }

        return result;
    }

    // --- Helpers ---

    /// <summary>
    /// Removes a specific item from a queue instance while preserving the original relative ordering of remaining items.
    /// </summary>
    /// <param name="queue">The queue instance to filter.</param>
    /// <param name="itemToRemove">The item payload to exclude.</param>
    private static void RemoveFromQueue(Queue<PriorityItem> queue, T itemToRemove)
    {
        var count = queue.Count;
        for (var i = 0; i < count; i++)
        {
            var current = queue.Dequeue();
            if (!EqualityComparer<T>.Default.Equals(current.Item, itemToRemove))
            {
                queue.Enqueue(current);
            }
        }
    }
    #endregion

    #region Nested Types
    /// <summary>
    /// Represents an internal container maintaining item state, priority level, and chronological ordering.
    /// </summary>
    private sealed class PriorityItem
    {
        #region Constructor
        /// <summary>
        /// Initializes a new instance of the <see cref="PriorityItem"/> class.
        /// </summary>
        /// <param name="item">The user item instance.</param>
        /// <param name="priority">The initial priority level.</param>
        /// <param name="enqueueTime">The UTC enqueue timestamp.</param>
        /// <param name="enqueueOrder">The monotonically increasing sequence index.</param>
        public PriorityItem(T item, int priority, DateTime enqueueTime, long enqueueOrder)
        {
            Item = item;
            Priority = priority;
            EnqueueTime = enqueueTime;
            EnqueueOrder = enqueueOrder;
        }
        #endregion

        #region Properties
        /// <summary>
        /// Gets the underlying payload item.
        /// </summary>
        public T Item { get; }

        /// <summary>
        /// Gets or sets the dynamic priority assigned to this item.
        /// </summary>
        public int Priority { get; set; }

        /// <summary>
        /// Gets the exact UTC timestamp when this item was initially enqueued.
        /// </summary>
        public DateTime EnqueueTime { get; }

        /// <summary>
        /// Gets the chronological FIFO sequence counter assigned at insertion.
        /// </summary>
        public long EnqueueOrder { get; }
        #endregion
    }
    #endregion
}