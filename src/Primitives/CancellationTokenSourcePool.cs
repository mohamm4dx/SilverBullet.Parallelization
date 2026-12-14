using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Pools <see cref="CancellationTokenSource"/> instances for callers that control all token users.
/// </summary>
/// <remarks>
/// Finish all operations and dispose registrations before returning a source.
/// 
/// <para><strong>Usage Pattern:</strong></para>
/// <code>
/// var cts = CancellationTokenSourcePool.Rent();
/// try
/// {
///     // Use cts.Token
/// }
/// finally
/// {
///     CancellationTokenSourcePool.Return(cts);
/// }
/// </code>
/// 
/// <para><strong>.NET Compatibility:</strong></para>
/// <list type="bullet">
/// <item>net11.0: Sources that fail <c>TryReset()</c> are discarded.</item>
/// <item>netstandard2.1: Uncanceled sources can be reused without resetting timers or registrations.
/// Use a new disposable source for timeouts on this target.</item>
/// </list>
/// </remarks>
public static class CancellationTokenSourcePool
{
    #region Fields

    private static readonly ObjectPool<CancellationTokenSource> _pool = new(
        factory: () => new CancellationTokenSource(),
        reset: ResetCancellationTokenSource,
        maxPoolSize: 256,
        enableDiagnostics: false
    );

    #endregion

    #region Public Methods

    /// <summary>
    /// Rents a <see cref="CancellationTokenSource"/> from the pool.
    /// </summary>
    /// <returns>A clean, non-cancelled <see cref="CancellationTokenSource"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static CancellationTokenSource Rent()
    {
        return _pool.Rent();
    }

    /// <summary>
    /// Returns a <see cref="CancellationTokenSource"/> to the pool for reuse.
    /// </summary>
    /// <param name="cts">The <see cref="CancellationTokenSource"/> to return. Must not be null.</param>
    /// <remarks>
    /// The pool discards canceled sources. Do not use the source or its tokens after returning it.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Return(CancellationTokenSource cts)
    {
        if (cts is null)
            return;

        _pool.Return(cts);
    }

    /// <summary>
    /// Rents a <see cref="CancellationTokenSource"/> with a timeout.
    /// </summary>
    /// <param name="timeout">The timeout duration.</param>
    /// <returns>A <see cref="CancellationTokenSource"/> that will cancel after the specified timeout.</returns>
    public static CancellationTokenSource RentWithTimeout(TimeSpan timeout)
    {
        var cts = Rent();
        cts.CancelAfter(timeout);
        return cts;
    }

    /// <summary>
    /// Rents a <see cref="CancellationTokenSource"/> linked to one or more tokens.
    /// </summary>
    /// <param name="token1">The first cancellation token to link.</param>
    /// <returns>A linked <see cref="CancellationTokenSource"/>.</returns>
    /// <remarks>
    /// Note: Linked CTS cannot be pooled efficiently due to registration disposal complexity.
    /// This method creates a new instance and does NOT use the pool.
    /// </remarks>
    public static CancellationTokenSource CreateLinkedTokenSource(CancellationToken token1)
    {
        // Linked CTS cannot be safely pooled due to registration complexity
        return CancellationTokenSource.CreateLinkedTokenSource(token1);
    }

    /// <summary>
    /// Rents a <see cref="CancellationTokenSource"/> linked to two tokens.
    /// </summary>
    /// <param name="token1">The first cancellation token to link.</param>
    /// <param name="token2">The second cancellation token to link.</param>
    /// <returns>A linked <see cref="CancellationTokenSource"/>.</returns>
    /// <remarks>
    /// Note: Linked CTS cannot be pooled efficiently due to registration disposal complexity.
    /// This method creates a new instance and does NOT use the pool.
    /// </remarks>
    public static CancellationTokenSource CreateLinkedTokenSource(CancellationToken token1, CancellationToken token2)
    {
        // Linked CTS cannot be safely pooled due to registration complexity
        return CancellationTokenSource.CreateLinkedTokenSource(token1, token2);
    }

    /// <summary>
    /// Clears all pooled instances. Useful for testing or memory-sensitive scenarios.
    /// </summary>
    public static void Clear()
    {
        _pool.Clear();
    }

    /// <summary>
    /// Gets diagnostic information about the pool.
    /// </summary>
    /// <returns>An empty diagnostics snapshot because this pool disables counters.</returns>
    public static ObjectPoolDiagnostics? GetDiagnostics()
    {
        return _pool.GetDiagnostics();
    }

    #endregion

    #region Private Methods

    /// <summary>
    /// Resets a <see cref="CancellationTokenSource"/> for reuse.
    /// </summary>
    /// <param name="cts">The CTS to reset.</param>
    /// <remarks>
    /// .NET 6+: Uses TryReset() for in-place reset.
    /// netstandard2.1: Reject canceled sources; other sources are not reset.
    /// </remarks>
    private static void ResetCancellationTokenSource(CancellationTokenSource cts)
    {
#if NET6_0_OR_GREATER
        // .NET 6+ has TryReset() - optimal path
        if (!cts.TryReset())
        {
            // TryReset failed (e.g., had registrations) - discard by throwing
            throw new InvalidOperationException("CancellationTokenSource cannot be reset.");
        }
#else
        // netstandard2.1: No TryReset available
        // We cannot safely reset a CTS in netstandard2.1, so we signal discard
        // The ObjectPool will handle this by discarding and creating new
        if (cts.IsCancellationRequested)
        {
            throw new InvalidOperationException("CancellationTokenSource is cancelled and cannot be reset in netstandard2.1.");
        }
        // If not cancelled, we can tentatively reuse it
        // Note: This is not 100% safe if there were registrations, but it's the best we can do
#endif
    }

    #endregion
}