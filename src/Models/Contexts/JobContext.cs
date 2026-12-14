using System.Collections.Concurrent;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides a thread-safe context for job execution, managing metadata, cancellation, and asynchronous pausing mechanisms.
/// </summary>
public sealed class JobContext
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobContext"/> class.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token to observe.</param>
    public JobContext(CancellationToken cancellationToken)
    {
        CancellationToken = cancellationToken;
    }
    #endregion

    #region Fields
    /// <summary>
    /// Thread-safe storage for executing job metadata.
    /// </summary>
    private readonly ConcurrentDictionary<string, object> _metadata = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Task completion source used to handle asynchronous pausing without blocking threads.
    /// </summary>
    private volatile TaskCompletionSource<bool>? _pauseTcs;

    /// <summary>
    /// Indicator of the pause state (0 = running, 1 = paused) for Interlocked operations.
    /// </summary>
    private int _isPaused = 0;
    #endregion

    #region Properties
    /// <summary>
    /// Gets a value indicating whether the job is currently paused.
    /// </summary>
    public bool IsPaused => _isPaused == 1;

    /// <summary>
    /// Gets the cancellation token used to abort the entire operation.
    /// </summary>
    public CancellationToken CancellationToken { get; }
    #endregion

    #region Methods
    // --- Pause & Resume Mechanisms ---
    /// <summary>
    /// Pauses the job execution. Subsequent calls to WaitIfPausedAsync will await asynchronously.
    /// </summary>
    public void Pause()
    {
        if (Interlocked.CompareExchange(ref _isPaused, 1, 0) == 0)
        {
            // Use RunContinuationsAsynchronously to prevent thread hijacking/deadlocks
            Interlocked.CompareExchange(ref _pauseTcs,
                new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously), null);
        }
    }

    /// <summary>
    /// Resumes the job execution and releases all waiting tasks.
    /// </summary>
    public void Resume()
    {
        if (Interlocked.CompareExchange(ref _isPaused, 0, 1) == 1)
        {
            var tcs = Interlocked.Exchange(ref _pauseTcs, null);
            tcs?.TrySetResult(true);
        }
    }

    /// <summary>
    /// Asynchronously waits if the context is currently paused. 
    /// Does not block system threads.
    /// </summary>
    public async ValueTask WaitIfPausedAsync()
    {
        // Capture both values atomically to avoid race condition
        var tcs = _pauseTcs;
        var isPaused = _isPaused == 1;

        // If not paused or TCS is null, return immediately
        if (!isPaused || tcs == null) return;

        using var reg = CancellationToken.UnsafeRegister(
            static (state, ct) => ((TaskCompletionSource<bool>)state!).TrySetCanceled(ct),
            tcs);
        try
        {
            await tcs.Task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
    }

    // --- Metadata Management ---
    /// <summary>
    /// Safely stores a key-value pair in the context metadata.
    /// </summary>
    /// <typeparam name="T">The type of the value.</typeparam>
    /// <param name="key">The unique identifier for the metadata.</param>
    /// <param name="value">The value to store.</param>
    public void SetMetadata<T>(string key, T value) where T : notnull => _metadata[key] = value;

    /// <summary>
    /// Safely retrieves a value from the context metadata.
    /// </summary>
    /// <typeparam name="T">The expected type of the value.</typeparam>
    /// <param name="key">The unique identifier of the metadata to retrieve.</param>
    /// <returns>The stored value cast to the specified type, or default if not found.</returns>
    public T? GetMetadata<T>(string key) =>
        _metadata.TryGetValue(key, out var val) && val is T typedVal ? typedVal : default;

    /// <summary>
    /// Checks if a specific key exists in the metadata.
    /// </summary>
    /// <param name="key">The key to locate.</param>
    /// <returns>True if the key exists, otherwise false.</returns>
    public bool ContainsMetadata(string key) => _metadata.ContainsKey(key);

    /// <summary>
    /// Attempts to remove and return the value that has the specified key from the metadata.
    /// </summary>
    /// <param name="key">The key of the element to remove.</param>
    /// <returns>True if the object was removed successfully; otherwise, false.</returns>
    public bool TryRemoveMetadata(string key) => _metadata.TryRemove(key, out _);

    /// <summary>
    /// Removes all keys and values from the metadata.
    /// </summary>
    public void ClearMetadata() => _metadata.Clear();
    #endregion
}