using System.Collections.Concurrent;

namespace SilverBullet.Parallelization.Tests.Engines.Pipeline;

/// <summary>
/// Tests for PipelineParallelizerOptions.StageTimeout property.
/// Verifies that StageTimeout applies to pipeline stages and overrides JobTimeout when set.
/// </summary>
public sealed class PipelineStageTimeoutTests
{
    #region StageTimeout Basic Tests
    [Fact]
    public async Task StageTimeout_WhenSet_ShouldTimeoutSlowStage()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            StageTimeout = TimeSpan.FromMilliseconds(100),
            JobTimeout = TimeSpan.FromSeconds(10) // Should be ignored in favor of StageTimeout
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();
        int failCount = 0;

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                await Task.Delay(500).ConfigureAwait(false); // Exceeds StageTimeout
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        pipeline.JobFailed += (_, e) => Interlocked.Increment(ref failCount);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Empty(output); // All should timeout
        Assert.Equal(3, failCount); // All 3 items should fail due to timeout
    }

    [Fact]
    public async Task StageTimeout_WhenNotSet_ShouldFallBackToJobTimeout()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            StageTimeout = null, // Not set
            JobTimeout = TimeSpan.FromMilliseconds(100) // Should be used
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();
        int failCount = 0;

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                await Task.Delay(500).ConfigureAwait(false); // Exceeds JobTimeout
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        pipeline.JobFailed += (_, e) => Interlocked.Increment(ref failCount);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Empty(output);
        Assert.Equal(3, failCount); // Should use JobTimeout
    }

    [Fact]
    public async Task StageTimeout_WithFastOperations_ShouldNotTimeout()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            StageTimeout = TimeSpan.FromSeconds(1) // Generous timeout
        };

        var inputs = Enumerable.Range(1, 10).ToArray();
        var output = new ConcurrentBag<string>();

        var pipeline = PipelineFactory
            .Create<int, string>(x => Task.FromResult(x.ToString()))
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(10, output.Count); // All should succeed
    }

    [Fact]
    public async Task StageTimeout_AppliesPerItem_NotPerBatch()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1, // Sequential
            StageTimeout = TimeSpan.FromMilliseconds(200)
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                // Each item takes 100ms - within per-item timeout
                await Task.Delay(100).ConfigureAwait(false);
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        // Even though total time is 300ms, each item is under 200ms timeout
        Assert.Equal(3, output.Count);
    }
    #endregion

    #region StageTimeout with Multiple Stages Tests
    [Fact]
    public async Task StageTimeout_AppliesTo_SecondStage()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1, // Sequential to ensure predictable order
            StageTimeout = TimeSpan.FromMilliseconds(150)
        };

        var inputs = new[] { 1, 2 };
        var output = new ConcurrentBag<string>();
        int failCount = 0;

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(50); // Well within timeout
                return x * 2;
            })
            .AddStep(async x =>
            {
                await Task.Delay(300); // Exceeds timeout
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        pipeline.JobFailed += (_, e) => Interlocked.Increment(ref failCount);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.True(failCount >= 1); // At least one should fail in second stage (timing-dependent)
        Assert.Empty(output); // No items should complete successfully
    }

    [Fact]
    public async Task StageTimeout_Zero_ShouldBeIgnored()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            StageTimeout = TimeSpan.Zero // Should be treated as "no timeout"
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                await Task.Delay(50).ConfigureAwait(false);
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(3, output.Count); // Should succeed without timeout
    }

    [Fact]
    public async Task StageTimeout_OverridesJobTimeout_WhenBothSet()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 3, // Process all in parallel to avoid queueing delays
            StageTimeout = TimeSpan.FromMilliseconds(500), // Generous buffer for system overhead
            JobTimeout = TimeSpan.FromMilliseconds(100) // Stricter, but should be ignored
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();
        int failCount = 0;

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                await Task.Delay(200).ConfigureAwait(false); // Between JobTimeout and StageTimeout
                return x.ToString();
            })
            .Build(inputs, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            }, options);

        pipeline.JobFailed += (_, e) => Interlocked.Increment(ref failCount);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(3, output.Count); // Should use StageTimeout (500ms), not JobTimeout (100ms)
        Assert.Equal(0, failCount);
    }
    #endregion
}
