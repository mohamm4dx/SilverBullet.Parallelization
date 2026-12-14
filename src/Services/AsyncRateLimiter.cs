namespace SilverBullet.Parallelization;

/// <summary>
/// Provides an asynchronous rate-limiting mechanism using a SemaphoreSlim
/// to control the maximum number of operations permitted within a specified time interval.
/// </summary>
public sealed class AsyncRateLimiter : IDisposable
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="AsyncRateLimiter"/> class using the specified policy.
    /// </summary>
    /// <param name="policy">The policy defining the rate limit settings.</param>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="policy"/> is null.</exception>
    public AsyncRateLimiter(RateLimitPolicy policy)
    {
        if (policy is null)
            throw new ArgumentNullException(nameof(policy));

        _resetInterval = policy.ResetInterval;
        _semaphore = new SemaphoreSlim(policy.MaxItems, policy.MaxItems);
    }
    #endregion

    #region Fields
    private readonly SemaphoreSlim _semaphore;
    private readonly TimeSpan _resetInterval;
    private readonly object _tokenLock = new object();
    private readonly Queue<DateTime> _tokenReleases = new Queue<DateTime>();
    #endregion

    #region Methods
    /// <summary>
    /// Asynchronously waits for a slot to become available. Once acquired,
    /// a background task releases the slot after the reset interval passes.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token that can be used to cancel the wait for a slot.</param>
    /// <returns>A task that completes when a slot has been acquired.</returns>
    /// <exception cref="OperationCanceledException">Thrown if <paramref name="cancellationToken"/> is canceled while waiting.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the limiter has been disposed.</exception>
    public ValueTask WaitAsync(CancellationToken cancellationToken = default)
    {
        // Fast path: slot immediately available
        if (_semaphore.CurrentCount > 0 && _semaphore.Wait(0, cancellationToken))
        {
            var releaseTime = DateTime.UtcNow.Add(_resetInterval);
            lock (_tokenLock)
            {
                _tokenReleases.Enqueue(releaseTime);
            }

            _ = ReleaseAfterIntervalAsync(releaseTime);
            return default;
        }

        // Slow path: need to wait asynchronously
        return WaitAsyncCore(cancellationToken);
    }

    private async ValueTask WaitAsyncCore(CancellationToken cancellationToken)
    {
        await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);

        var releaseTime = DateTime.UtcNow.Add(_resetInterval);
        lock (_tokenLock)
        {
            _tokenReleases.Enqueue(releaseTime);
        }

        _ = ReleaseAfterIntervalAsync(releaseTime);
    }

    /// <summary>
    /// Releases all resources used by the <see cref="AsyncRateLimiter"/>.
    /// </summary>
    public void Dispose()
    {
        _semaphore.Dispose();
    }

    // The delay ignores caller cancellation so an acquired slot is always held for the full interval.
    private async Task ReleaseAfterIntervalAsync(DateTime releaseTime)
    {
        try
        {
            var delay = releaseTime - DateTime.UtcNow;
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay).ConfigureAwait(false);
            }

            lock (_tokenLock)
            {
                if (_tokenReleases.Count > 0 && _tokenReleases.Peek() == releaseTime)
                {
                    _tokenReleases.Dequeue();
                }
            }

            _semaphore.Release();
        }
        catch (ObjectDisposedException)
        {
            // The limiter was disposed before the interval elapsed; there is nothing left to release.
        }
    }
    #endregion
}