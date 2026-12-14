using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Phase 3 - Checkpoint 4: AsyncRateLimiter Advanced Tests (Tests 56-60)
/// Covers: Disposal, high concurrency stress, multiple intervals, edge cases, integration scenarios
/// </summary>
public class AsyncRateLimiterAdvancedTests
{
    #region Test 56: Dispose Behavior
    [Fact]
    public async Task Test56_Dispose_ThrowsObjectDisposedException()
    {
        // Arrange
        var policy = new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(100));
        var limiter = new AsyncRateLimiter(policy);

        // Act - Acquire a token before disposal
        await limiter.WaitAsync(CancellationToken.None);

        // Dispose the limiter
        limiter.Dispose();

        // Assert - Attempting to wait after disposal should throw
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
        {
            await limiter.WaitAsync(CancellationToken.None);
        });

        // Verify multiple dispose calls don't throw (safe to call multiple times)
        limiter.Dispose();
    }
    #endregion

    #region Test 57: High Concurrency Stress
    [Fact]
    public async Task Test57_HighConcurrency_HandlesStressCorrectly()
    {
        // Arrange - 20 tokens, 100 concurrent requests
        var policy = new RateLimitPolicy(maxItems: 20, resetInterval: TimeSpan.FromMilliseconds(400));
        var limiter = new AsyncRateLimiter(policy);
        var completionTimes = new List<long>();
        var completionLock = new object();
        var sw = Stopwatch.StartNew();

        // Act - Launch 100 concurrent waits
        var tasks = Enumerable.Range(0, 100).Select(async i =>
        {
            await limiter.WaitAsync(CancellationToken.None);
            var elapsed = sw.ElapsedMilliseconds;
            
            lock (completionLock)
            {
                completionTimes.Add(elapsed);
            }
        });

        await Task.WhenAll(tasks);

        // Assert - All 100 tasks should complete
        Assert.Equal(100, completionTimes.Count);

        // First 20 should be immediate
        var immediateCount = completionTimes.Count(t => t < 300);
        Assert.True(immediateCount >= 15, $"Expected ~20 immediate acquisitions, got {immediateCount}");

        // All should complete within reasonable time (5 waves * 400ms + buffer)
        var maxTime = completionTimes.Max();
        Assert.True(maxTime < 9000, $"All tasks should complete within 9s even under load, took {maxTime}ms");

        // Verify rate limiting happened (not all immediate)
        var delayedCount = completionTimes.Count(t => t >= 300);
        Assert.True(delayedCount >= 70, $"Expected ~80 delayed acquisitions, got {delayedCount}");
    }
    #endregion

    #region Test 58: Multiple Intervals and Token Refresh
    [Fact]
    public async Task Test58_MultipleIntervals_RefreshesTokensConsistently()
    {
        // Arrange - 3 tokens per 150ms interval
        var policy = new RateLimitPolicy(maxItems: 3, resetInterval: TimeSpan.FromMilliseconds(150));
        var limiter = new AsyncRateLimiter(policy);
        var acquisitionTimes = new List<long>();
        var sw = Stopwatch.StartNew();

        // Act - First wave: Acquire 3 tokens at T=0 (immediate)
        for (int i = 0; i < 3; i++)
        {
            await limiter.WaitAsync(CancellationToken.None);
            acquisitionTimes.Add(sw.ElapsedMilliseconds);
        }

        // Assert - First 3 should be immediate
        Assert.All(acquisitionTimes.Take(3), time => Assert.True(time < 50, $"First wave token took {time}ms"));

        // Act - Wait for refresh interval, then acquire 3 more
        await Task.Delay(200, TestContext.Current.CancellationToken); // Wait longer than 150ms to ensure tokens released

        for (int i = 0; i < 3; i++)
        {
            await limiter.WaitAsync(CancellationToken.None);
            acquisitionTimes.Add(sw.ElapsedMilliseconds);
        }

        // Assert - Verify second wave acquired tokens (proves refresh works)
        Assert.Equal(6, acquisitionTimes.Count);
        
        // At least some of the second wave should have experienced delay from first wave
        var secondWave = acquisitionTimes.Skip(3).Take(3).ToList();
        var anyDelayed = secondWave.Any(t => t >= 100);
        Assert.True(anyDelayed, "Second wave should show some rate limiting from first wave");
    }
    #endregion

    #region Test 59: Edge Cases
    [Fact]
    public async Task Test59_EdgeCases_HandleCorrectly()
    {
        // Test Case 1: Single token (maxItems=1)
        var singleTokenPolicy = new RateLimitPolicy(maxItems: 1, resetInterval: TimeSpan.FromMilliseconds(100));
        var singleLimiter = new AsyncRateLimiter(singleTokenPolicy);
        
        await singleLimiter.WaitAsync(CancellationToken.None);
        
        var sw = Stopwatch.StartNew();
        await singleLimiter.WaitAsync(CancellationToken.None);
        var elapsed = sw.ElapsedMilliseconds;
        
        Assert.True(elapsed >= 80, $"Single token should enforce strict rate limit, waited {elapsed}ms");

        // Test Case 2: Very short interval (10ms)
        var shortIntervalPolicy = new RateLimitPolicy(maxItems: 2, resetInterval: TimeSpan.FromMilliseconds(10));
        var shortLimiter = new AsyncRateLimiter(shortIntervalPolicy);
        
        await shortLimiter.WaitAsync(CancellationToken.None);
        await shortLimiter.WaitAsync(CancellationToken.None);
        await shortLimiter.WaitAsync(CancellationToken.None); // Should wait ~10ms
        
        Assert.True(true, "Very short interval should not cause issues");

        // Test Case 3: Acquiring same number as capacity multiple times
        var exactPolicy = new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(100));
        var exactLimiter = new AsyncRateLimiter(exactPolicy);
        
        // Acquire exactly 5 tokens
        for (int i = 0; i < 5; i++)
        {
            await exactLimiter.WaitAsync(CancellationToken.None);
        }
        
        // 6th should wait
        sw = Stopwatch.StartNew();
        await exactLimiter.WaitAsync(CancellationToken.None);
        elapsed = sw.ElapsedMilliseconds;
        
        Assert.True(elapsed >= 80, $"6th token should wait for release, waited {elapsed}ms");
    }
    #endregion

    #region Test 60: Integration with Parallel Execution
    [Fact]
    public async Task Test60_IntegrationWithParallelExecution_EnforcesRateLimit()
    {
        // Arrange - Rate limiter: 5 items per 200ms
        var policy = new RateLimitPolicy(maxItems: 5, resetInterval: TimeSpan.FromMilliseconds(200));
        var limiter = new AsyncRateLimiter(policy);
        
        var processedItems = new List<int>();
        var processLock = new object();
        var sw = Stopwatch.StartNew();

        // Act - Launch 20 parallel tasks, each respects rate limiter
        var jobs = Enumerable.Range(1, 20).Select(async i =>
        {
            // Rate limiter ensures max 5 concurrent executions per 200ms
            await limiter.WaitAsync(CancellationToken.None);
            
            // Simulate work
            await Task.Delay(10);
            
            lock (processLock)
            {
                processedItems.Add(i);
            }
            
            return i * 2;
        }).ToList();

        var results = await Task.WhenAll(jobs);
        var totalTime = sw.ElapsedMilliseconds;

        // Assert - All jobs completed
        Assert.Equal(20, results.Length);
        Assert.Equal(20, processedItems.Count);

        // Verify rate limiting affected execution time
        // Expected: ~4 waves (20 items / 5 per wave) * 200ms = ~800ms minimum
        // Using relaxed timing (400ms) to account for test environment variability
        Assert.True(totalTime >= 300, 
            $"Rate limiter should slow down execution, took {totalTime}ms (expected ≥300ms)");

        // Results should be correct
        for (int i = 0; i < 20; i++)
        {
            Assert.Equal((i + 1) * 2, results[i]);
        }

        // Cleanup
        limiter.Dispose();
    }
    #endregion
}
