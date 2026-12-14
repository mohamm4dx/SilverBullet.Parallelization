#if !NET6_0_OR_GREATER
using System;
using System.Threading;

namespace SilverBullet.Parallelization;

internal static class CancellationTokenExtensions
{
    #region Methods
    /// <summary>
    /// Polyfill for <c>CancellationToken.UnsafeRegister</c> (.NET 6+).
    /// Falls back to <c>Register</c>, so the same callback behavior applies, but the ExecutionContext is captured.
    /// </summary>
    /// <param name="cancellationToken">The token to register against.</param>
    /// <param name="callback">The callback invoked with <paramref name="state"/> and the token on cancellation.</param>
    /// <param name="state">The state passed to <paramref name="callback"/>.</param>
    /// <returns>A registration that can be disposed to unregister the callback.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="callback"/> is <c>null</c>.</exception>
    public static CancellationTokenRegistration UnsafeRegister(
        this CancellationToken cancellationToken,
        Action<object?, CancellationToken> callback,
        object? state)
    {
        if (callback is null) throw new ArgumentNullException(nameof(callback));

        // Pack state + token into a Tuple (reference type, avoids boxing a ValueTuple).
        var packed = Tuple.Create(callback, state, cancellationToken);

        return cancellationToken.Register(
            static s =>
            {
                var t = (Tuple<Action<object?, CancellationToken>, object?, CancellationToken>)s!;
                t.Item1(t.Item2, t.Item3);
            },
            packed,
            useSynchronizationContext: false);
    }
    #endregion
}
#endif