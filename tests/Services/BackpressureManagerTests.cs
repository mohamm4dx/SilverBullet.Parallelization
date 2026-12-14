using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Tests for <see cref="BackpressureManager"/> backpressure management functionality.
/// </summary>
public sealed class BackpressureManagerTests
{
    #region Test086
    [Fact]
    public async Task Test86_BlockStrategy_BlocksWhenQueueFull()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 3, strategy: BackpressureStrategy.Block);
        using var manager = new BackpressureManager(policy);

        // Act - Fill the queue
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.True(manager.IsAtCapacity);

        // Try to acquire one more slot - should block
        var acquireTask = manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await Task.Delay(100, TestContext.Current.CancellationToken); // Give it time to block

        Assert.False(acquireTask.IsCompleted); // Should still be waiting

        // Release a slot
        manager.ReleaseSlot();
        await Task.Delay(50, TestContext.Current.CancellationToken);

        // Now the acquire should complete
        var result = await acquireTask;

        // Assert
        Assert.True(result);
        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.Equal(0, manager.DroppedItemsCount);
    }
    #endregion

    #region Test087
    [Fact]
    public async Task Test87_DropOldestStrategy_DropsOldestWhenFull()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 3, strategy: BackpressureStrategy.DropOldest);
        using var manager = new BackpressureManager(policy);

        // Act - Fill the queue
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.True(manager.IsAtCapacity);

        // Try to acquire one more - should drop oldest and add new
        var result = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        // Assert
        Assert.True(result);
        Assert.Equal(3, manager.CurrentQueueSize); // Still at capacity
        Assert.Equal(1, manager.DroppedItemsCount); // One item dropped
    }
    #endregion

    #region Test088
    [Fact]
    public async Task Test88_DropNewestStrategy_DropsNewestWhenFull()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 3, strategy: BackpressureStrategy.DropNewest);
        using var manager = new BackpressureManager(policy);

        // Act - Fill the queue
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.True(manager.IsAtCapacity);

        // Try to acquire one more - should drop the new item
        var result = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        // Assert
        Assert.False(result); // New item was dropped
        Assert.Equal(3, manager.CurrentQueueSize); // Queue unchanged
        Assert.Equal(1, manager.DroppedItemsCount); // One item dropped
    }
    #endregion

    #region Test089
    [Fact]
    public async Task Test89_ThrowExceptionStrategy_ThrowsWhenFull()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 3, strategy: BackpressureStrategy.ThrowException);
        using var manager = new BackpressureManager(policy);

        // Act - Fill the queue
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.True(manager.IsAtCapacity);

        // Assert - Try to acquire one more should throw
        await Assert.ThrowsAsync<RateLimitExceededException>(
            async () => await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken));

        Assert.Equal(3, manager.CurrentQueueSize);
        Assert.Equal(0, manager.DroppedItemsCount); // No items dropped, exception thrown instead
    }
    #endregion

    #region Test090
    [Fact]
    public async Task Test90_AutomaticThrottling_TracksHighUtilization()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 10, strategy: BackpressureStrategy.Block);
        using var manager = new BackpressureManager(policy);

        // Act - Fill queue to 90%+ capacity to trigger throttling
        for (int i = 0; i < 9; i++)
        {
            await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        }

        // Assert
        Assert.Equal(9, manager.CurrentQueueSize);
        Assert.True(manager.QueueUtilization >= 0.9);
        Assert.True(manager.ThrottleCount > 0); // Throttle should have been triggered
    }
    #endregion

    #region Test091
    [Fact]
    public async Task Test91_PressureMetrics_AccurateTracking()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 5, strategy: BackpressureStrategy.DropNewest);
        using var manager = new BackpressureManager(policy);

        // Act - Fill queue and attempt to overflow
        for (int i = 0; i < 5; i++)
        {
            await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        }

        // Try to add 3 more (should be dropped)
        var result1 = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        var result2 = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        var result3 = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        // Release 2 slots
        manager.ReleaseSlot();
        manager.ReleaseSlot();

        // Add 2 more (should succeed)
        var result4 = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        var result5 = await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        // Assert
        Assert.False(result1);
        Assert.False(result2);
        Assert.False(result3);
        Assert.True(result4);
        Assert.True(result5);

        Assert.Equal(5, manager.CurrentQueueSize);
        Assert.Equal(3, manager.DroppedItemsCount);
        Assert.Equal(1.0, manager.QueueUtilization); // 100% utilization
        Assert.True(manager.IsAtCapacity);
        Assert.True(manager.DropRate > 0); // Drop rate should be positive
    }
    #endregion

    #region Test092
    [Fact]
    public async Task Test92_AdaptiveQueueSizing_IncreasesUnderPressure()
    {
        // Arrange
        var policy = new BackpressurePolicy(
            maxQueueSize: 10,
            strategy: BackpressureStrategy.Block,
            enableAdaptiveQueueSizing: true,
            minQueueSize: 5,
            maxAdaptiveQueueSize: 50);
        using var manager = new BackpressureManager(policy);

        // Act - Fill queue to trigger adaptation
        for (int i = 0; i < 9; i++)
        {
            await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        }

        var initialSize = policy.MaxQueueSize;
        
        // Trigger adaptation (high utilization)
        manager.AdaptQueueSize(targetUtilization: 0.7);
        
        var adaptedSize = policy.MaxQueueSize;

        // Assert
        Assert.Equal(10, initialSize);
        Assert.True(adaptedSize > initialSize); // Queue size should increase
        Assert.True(adaptedSize <= 50); // Should not exceed max
    }
    #endregion

    #region Test093
    [Fact]
    public async Task Test93_AdaptiveQueueSizing_DecreasesUnderLowUtilization()
    {
        // Arrange
        var policy = new BackpressurePolicy(
            maxQueueSize: 20,
            strategy: BackpressureStrategy.Block,
            enableAdaptiveQueueSizing: true,
            minQueueSize: 5,
            maxAdaptiveQueueSize: 50);
        using var manager = new BackpressureManager(policy);

        // Act - Add only a few items (low utilization)
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        var initialSize = policy.MaxQueueSize;
        
        // Trigger adaptation (low utilization)
        manager.AdaptQueueSize(targetUtilization: 0.7);
        
        var adaptedSize = policy.MaxQueueSize;

        // Assert
        Assert.Equal(20, initialSize);
        Assert.True(adaptedSize < initialSize); // Queue size should decrease
        Assert.True(adaptedSize >= 5); // Should not go below min
    }
    #endregion

    #region Test094
    [Fact]
    public async Task Test94_ResetMetrics_ClearsAllCounters()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 3, strategy: BackpressureStrategy.DropNewest);
        using var manager = new BackpressureManager(policy);

        // Act - Generate some activity
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken); // This will be dropped

        Assert.True(manager.DroppedItemsCount > 0);

        // Reset metrics
        manager.ResetMetrics();

        // Assert
        Assert.Equal(0, manager.DroppedItemsCount);
        Assert.Equal(0, manager.ThrottleCount);
        Assert.Equal(3, manager.CurrentQueueSize); // Current queue size not affected
    }
    #endregion

    #region Test095
    [Fact]
    public async Task Test95_Cancellation_PropagatesToBlockStrategy()
    {
        // Arrange
        var policy = new BackpressurePolicy(maxQueueSize: 2, strategy: BackpressureStrategy.Block);
        using var manager = new BackpressureManager(policy);
        using var cts = new CancellationTokenSource();

        // Act - Fill the queue
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);
        await manager.TryAcquireSlotAsync(TestContext.Current.CancellationToken);

        // Try to acquire with cancellation token
        cts.CancelAfter(100);

        // Assert
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await manager.TryAcquireSlotAsync(cts.Token));
    }
    #endregion
}
