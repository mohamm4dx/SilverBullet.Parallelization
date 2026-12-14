using System;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Phase 3 Checkpoint 3: AsyncRateLimiter Core Tests (Tests 51-55)
/// Validates rate limiting, token bucket behavior, and basic operations.
/// </summary>
public sealed class AsyncRateLimiterCoreTests
{
    #region Test 51: Basic Instantiation and Policy Validation
    [Fact]
    public void Test51_BasicInstantiation_ValidatesPolicyParameters()
    {
        // Test invalid parameters
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RateLimitPolicy(maxItems: 0, resetInterval: TimeSpan.FromSeconds(1)));

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RateLimitPolicy(maxItems: -1, resetInterval: TimeSpan.FromSeconds(1)));

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.Zero));

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(-1)));

        // Test valid creation
        var validPolicy = new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(100));
        Assert.NotNull(validPolicy);
        Assert.Equal(5, validPolicy.MaxItems);
        Assert.Equal(TimeSpan.FromMilliseconds(100), validPolicy.ResetInterval);

        var limiter = new AsyncRateLimiter(validPolicy);
        Assert.NotNull(limiter);
    }
    #endregion

    #region Test 52: Rate Limiting with Sequential Waits
    [Fact]
    public async Task Test52_SequentialWaits_EnforcesRateLimit()
    {
        // Arrange
        var policy = new RateLimitPolicy(maxItems: 3, resetInterval: TimeSpan.FromMilliseconds(200));
        var limiter = new AsyncRateLimiter(policy);
        var sw = Stopwatch.StartNew();

        // Act - First 3 waits should succeed immediately
        await limiter.WaitAsync(CancellationToken.None);
        await limiter.WaitAsync(CancellationToken.None);
        await limiter.WaitAsync(CancellationToken.None);

        var elapsedAfter3 = sw.ElapsedMilliseconds;
        Assert.True(elapsedAfter3 < 150, $"First 3 waits should complete quickly, took {elapsedAfter3}ms");

        // 4th wait must block at least one interval (upper bound is environment-dependent)
        var before4 = sw.ElapsedMilliseconds;
        await limiter.WaitAsync(CancellationToken.None);
        var blocked = sw.ElapsedMilliseconds - before4;

        Assert.True(blocked >= 150, $"4th wait should block ~200ms, blocked only {blocked}ms");
        Assert.True(blocked < 5000, $"4th wait blocked far too long: {blocked}ms");
    }
    #endregion

    #region Test 53: Rate Limiting with Concurrent Waits
    [Fact]
    public async Task Test53_ConcurrentWaits_EnforcesRateLimit()
    {
        // Arrange
        var policy = new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(400));
        var limiter = new AsyncRateLimiter(policy);
        var sw = Stopwatch.StartNew();
        var completionTimes = new long[10];

        // Act - Launch 10 concurrent waits
        var tasks = Enumerable.Range(0, 10).Select(async i =>
        {
            await limiter.WaitAsync(CancellationToken.None);
            completionTimes[i] = sw.ElapsedMilliseconds;
        }).ToArray();

        await Task.WhenAll(tasks);

        // Assert - First 5 should complete quickly
        var first5 = completionTimes.Take(5).OrderBy(t => t).ToArray();
        Assert.All(first5, time => Assert.True(time < 300, $"First 5 should complete quickly, got {time}ms"));

        // Next 5 should wait ~400ms
        var next5 = completionTimes.Skip(5).OrderBy(t => t).ToArray();
        Assert.All(next5, time => Assert.True(time >= 350 && time <= 2000,
            $"Next 5 should wait ~400ms, got {time}ms"));
    }
    #endregion

    #region Test 54: Token Release After Interval
    [Fact]
    public async Task Test54_TokenRelease_AfterInterval()
    {
        // Arrange - maxItems=2, so first 2 should be immediate, 3rd should wait
        var policy = new RateLimitPolicy(maxItems: 2, resetInterval: TimeSpan.FromMilliseconds(150));
        var limiter = new AsyncRateLimiter(policy);
        var sw = Stopwatch.StartNew();

        // Act - Acquire first 2 tokens (should be immediate)
        await limiter.WaitAsync(CancellationToken.None);
        await limiter.WaitAsync(CancellationToken.None);
        var firstTwoTime = sw.ElapsedMilliseconds;

        // Assert - First 2 should be immediate
        Assert.True(firstTwoTime < 50, $"First 2 tokens should be immediate, took {firstTwoTime}ms");

        // Act - Start 3rd acquisition (should block until a token is released)
        var thirdTokenStart = sw.ElapsedMilliseconds;
        await limiter.WaitAsync(CancellationToken.None);
        var thirdTokenEnd = sw.ElapsedMilliseconds;
        var thirdTokenWait = thirdTokenEnd - thirdTokenStart;

        // Assert - 3rd token should have waited for token release (proves rate limiting works)
        Assert.True(thirdTokenWait >= 100, 
            $"3rd token should wait ~150ms for a token to be released, only waited {thirdTokenWait}ms");

        // Verify token was eventually acquired (lenient timeout for test environment load)
        Assert.True(thirdTokenEnd < 2000, 
            $"3rd token should be acquired within reasonable time even under load, took {thirdTokenEnd}ms");
    }
    #endregion

    #region Test 55: Cancellation During Wait
    [Fact]
    public async Task Test55_Cancellation_ThrowsOperationCanceled()
    {
        // Arrange
        var policy = new RateLimitPolicy(maxItems: 1, resetInterval: TimeSpan.FromMilliseconds(500));
        var limiter = new AsyncRateLimiter(policy);

        // Act - Acquire 1 token (exhausts capacity)
        await limiter.WaitAsync(CancellationToken.None);

        // Launch 2nd wait with cancellation token
        using var cts = new CancellationTokenSource(100);

        // Assert - Should throw OperationCanceledException
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await limiter.WaitAsync(cts.Token));

        // Verify limiter still functional after cancellation
        await Task.Delay(600, TestContext.Current.CancellationToken); // Wait for token release
        var exception = await Record.ExceptionAsync(async () =>
            await limiter.WaitAsync(CancellationToken.None));

        Assert.Null(exception);
    }
    #endregion
}
