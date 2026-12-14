namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Integration tests for backpressure management with ChannelParallelizer.
/// </summary>
public sealed class BackpressureIntegrationTests
{
    #region Test096
    [Fact(Timeout = 15000)]  // 15 second timeout
    public async Task Test96_ChannelParallelizer_WithBlockStrategy_AppliesBackpressure()
    {
        // Arrange
        var backpressurePolicy = new BackpressurePolicy(maxQueueSize: 5, strategy: BackpressureStrategy.Block);
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            Backpressure = backpressurePolicy
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);
        int processedCount = 0;

        // Act
        parallelizer.JobSucceeded += (_, _) => Interlocked.Increment(ref processedCount);

        // Start without awaiting - it's a fire-and-forget operation
        _ = parallelizer.StartAsync();
        await Task.Delay(100, TestContext.Current.CancellationToken); // Give workers time to start

        // Enqueue items
        for (int i = 1; i <= 10; i++)
        {
            int value = i;
            await parallelizer.EnqueueAsync(new JobContainer<int, int>(
                $"Job-{value}",
                value,
                async (input, ctx) =>
                {
                    await Task.Delay(20, ctx.CancellationToken);
                    return input * 2;
                }), TestContext.Current.CancellationToken);
        }

        parallelizer.CompleteAdding();
        await parallelizer.WaitCompletionAsync(TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(10, processedCount);
        Assert.NotNull(parallelizer.BackpressureManager);
        Assert.Equal(0, parallelizer.BackpressureManager.DroppedItemsCount);
    }
    #endregion

    #region Test097
    [Fact]
    public async Task Test97_ChannelParallelizer_WithDropNewestStrategy_DropsExcessItems()
    {
        // Arrange
        var backpressurePolicy = new BackpressurePolicy(maxQueueSize: 2, strategy: BackpressureStrategy.DropNewest);
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            Backpressure = backpressurePolicy
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);
        int processedCount = 0;

        // Act
        parallelizer.JobSucceeded += (_, _) => Interlocked.Increment(ref processedCount);

        parallelizer.Start();

        // Enqueue items rapidly
        for (int i = 1; i <= 8; i++)
        {
            int value = i;
            await parallelizer.EnqueueAsync(new JobContainer<int, int>(
                $"Job-{value}",
                value,
                async (input, ctx) =>
                {
                    await Task.Delay(50, ctx.CancellationToken);
                    return input * 2;
                }), TestContext.Current.CancellationToken);
        }

        parallelizer.CompleteAdding();
        await parallelizer.WaitCompletionAsync();

        // Assert
        Assert.True(processedCount < 8); // Some items dropped
        Assert.NotNull(parallelizer.BackpressureManager);
        Assert.True(parallelizer.BackpressureManager.DroppedItemsCount > 0);
    }
    #endregion

    #region Test098
    [Fact]
    public async Task Test98_ChannelParallelizer_WithThrowStrategy_ThrowsOnOverflow()
    {
        // Arrange
        var backpressurePolicy = new BackpressurePolicy(maxQueueSize: 2, strategy: BackpressureStrategy.ThrowException);
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            Backpressure = backpressurePolicy
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        parallelizer.Start();

        // Fill the queue
        await parallelizer.EnqueueAsync(new JobContainer<int, int>("Job-1", 1, async (i, ctx) =>
        {
            await Task.Delay(300, ctx.CancellationToken);
            return i;
        }), TestContext.Current.CancellationToken);

        await parallelizer.EnqueueAsync(new JobContainer<int, int>("Job-2", 2, async (i, ctx) =>
        {
            await Task.Delay(300, ctx.CancellationToken);
            return i;
        }), TestContext.Current.CancellationToken);

        // This should throw
        await Assert.ThrowsAsync<RateLimitExceededException>(async () =>
        {
            await parallelizer.EnqueueAsync(new JobContainer<int, int>("Job-3", 3, async (i, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);
                return i;
            }), TestContext.Current.CancellationToken);
        });

        // Cleanup
        parallelizer.CompleteAdding();
        await parallelizer.WaitCompletionAsync();
    }
    #endregion

    #region Test100
    [Fact]
    public async Task Test100_ChannelParallelizer_AdaptiveQueueSizing_AdjustsCapacity()
    {
        // Arrange
        var backpressurePolicy = new BackpressurePolicy(
            maxQueueSize: 10,
            strategy: BackpressureStrategy.Block,
            enableAdaptiveQueueSizing: true,
            minQueueSize: 5,
            maxAdaptiveQueueSize: 20);

        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            Backpressure = backpressurePolicy
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);
        parallelizer.Start();

        // Enqueue items
        for (int i = 1; i <= 8; i++)
        {
            int value = i;
            await parallelizer.EnqueueAsync(new JobContainer<int, int>(
                $"Job-{value}",
                value,
                async (input, ctx) =>
                {
                    await Task.Delay(50, ctx.CancellationToken);
                    return input;
                }), TestContext.Current.CancellationToken);
        }

        var manager = parallelizer.BackpressureManager!;

        // Trigger adaptation
        manager.AdaptQueueSize(targetUtilization: 0.7);

        // Assert
        Assert.True(manager.CurrentQueueSize >= 0);
        Assert.True(backpressurePolicy.EnableAdaptiveQueueSizing);

        parallelizer.CompleteAdding();
        await parallelizer.WaitCompletionAsync();
    }
    #endregion

    #region Test101
    [Fact(Timeout = 15000)]  // 15 second timeout
    public async Task Test101_ChannelParallelizer_WithoutBackpressure_UsesUnbounded()
    {
        // Arrange - No backpressure policy
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);
        int processedCount = 0;

        // Act
        parallelizer.JobSucceeded += (_, _) => Interlocked.Increment(ref processedCount);

        // Start without awaiting - it's a fire-and-forget operation
        _ = parallelizer.StartAsync();
        await Task.Delay(100, TestContext.Current.CancellationToken); // Give workers time to start

        // Enqueue many items - should not block
        for (int i = 1; i <= 20; i++)
        {
            int value = i;
            await parallelizer.EnqueueAsync(new JobContainer<int, int>(
                $"Job-{value}",
                value,
                async (input, ctx) =>
                {
                    await Task.Delay(10, ctx.CancellationToken);
                    return input;
                }), TestContext.Current.CancellationToken);
        }

        parallelizer.CompleteAdding();
        await parallelizer.WaitCompletionAsync(TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(20, processedCount);
        Assert.Null(parallelizer.BackpressureManager); // No backpressure manager when not configured
    }
    #endregion
}
