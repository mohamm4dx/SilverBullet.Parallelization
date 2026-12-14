namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Unit tests for the EventBatcher infrastructure component.
/// Validates batching behavior, flush triggers, thread safety, and disposal semantics.
/// </summary>
public sealed class EventBatcherTests : IDisposable
{
    #region Fields
    private readonly List<IReadOnlyList<int>> _receivedBatches = new();
    private readonly object _lock = new();
    #endregion

    #region Setup
    public void Dispose()
    {
        _receivedBatches.Clear();
    }

    private void OnBatchReceived(IReadOnlyList<int> batch)
    {
        lock (_lock)
        {
            _receivedBatches.Add(batch.ToList());
        }
    }
    #endregion

    #region Tests
    [Fact]
    public void Constructor_WithValidParameters_Succeeds()
    {
        // Act
        using var batcher = new EventBatcher<int>(
            batch => { },
            maxBatchSize: 50,
            flushInterval: TimeSpan.FromMilliseconds(100));

        // Assert
        Assert.NotNull(batcher);
    }

    [Fact]
    public void Constructor_WithNullHandler_ThrowsArgumentNullException()
    {
        // Act & Assert
        Assert.Throws<ArgumentNullException>(() =>
            new EventBatcher<int>(null!, maxBatchSize: 10));
    }

    [Fact]
    public void Constructor_WithInvalidBatchSize_ThrowsArgumentOutOfRangeException()
    {
        // Act & Assert
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new EventBatcher<int>(batch => { }, maxBatchSize: 0));

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new EventBatcher<int>(batch => { }, maxBatchSize: -1));
    }

    [Fact]
    public void Add_SingleItem_DoesNotFlushImmediately()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10));

        // Act
        batcher.Add(1);
        Thread.Sleep(50); // Allow time for any erroneous flush

        // Assert
        lock (_lock)
        {
            Assert.Empty(_receivedBatches);
        }
    }

    [Fact]
    public void Add_ReachingMaxBatchSize_FlushesImmediately()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 10,
            flushInterval: TimeSpan.FromSeconds(10));

        // Act
        for (int i = 0; i < 10; i++)
        {
            batcher.Add(i);
        }

        Thread.Sleep(100); // Allow flush to complete

        // Assert
        lock (_lock)
        {
            Assert.Single(_receivedBatches);
            Assert.Equal(10, _receivedBatches[0].Count);
        }
    }

    [Fact]
    public void Flush_WithPendingItems_DeliversBatch()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10));

        batcher.Add(1);
        batcher.Add(2);
        batcher.Add(3);

        // Act
        batcher.Flush();
        Thread.Sleep(50);

        // Assert
        lock (_lock)
        {
            Assert.Single(_receivedBatches);
            Assert.Equal(3, _receivedBatches[0].Count);
            Assert.Equal(new[] { 1, 2, 3 }, _receivedBatches[0]);
        }
    }

    [Fact]
    public void Flush_WithNoItems_DoesNotInvokeHandler()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10));

        // Act
        batcher.Flush();
        Thread.Sleep(50);

        // Assert
        lock (_lock)
        {
            Assert.Empty(_receivedBatches);
        }
    }

    [Fact]
    public async Task FlushInterval_AutomaticallyFlushesAfterDelay()
    {
        // Arrange
        var flushed = new TaskCompletionSource<int[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var batcher = new EventBatcher<int>(
            batch => flushed.TrySetResult(batch.ToArray()),
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromMilliseconds(100));

        // Act
        batcher.Add(1);
        batcher.Add(2);
        var received = await flushed.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        // Assert
        Assert.Contains(1, received);
        Assert.Contains(2, received);
    }

    [Fact]
    public void Add_ConcurrentCalls_ThreadSafe()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 1000,
            flushInterval: TimeSpan.FromSeconds(10));

        const int threadCount = 10;
        const int itemsPerThread = 100;
        var threads = new Thread[threadCount];

        // Act
        for (int t = 0; t < threadCount; t++)
        {
            int threadId = t;
            threads[t] = new Thread(() =>
            {
                for (int i = 0; i < itemsPerThread; i++)
                {
                    batcher.Add(threadId * itemsPerThread + i);
                }
            });
            threads[t].Start();
        }

        foreach (var thread in threads)
        {
            thread.Join();
        }

        batcher.Flush();
        Thread.Sleep(100);

        // Assert
        lock (_lock)
        {
            var allItems = _receivedBatches.SelectMany(b => b).ToList();
            Assert.Equal(threadCount * itemsPerThread, allItems.Count);
            Assert.Equal(threadCount * itemsPerThread, allItems.Distinct().Count());
        }
    }

    [Fact]
    public void Dispose_WithFlushOnDispose_FlushesRemainingItems()
    {
        // Arrange
        var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10),
            flushOnDispose: true);

        batcher.Add(1);
        batcher.Add(2);

        // Act
        batcher.Dispose();
        Thread.Sleep(50);

        // Assert
        lock (_lock)
        {
            Assert.Single(_receivedBatches);
            Assert.Equal(2, _receivedBatches[0].Count);
        }
    }

    [Fact]
    public void Dispose_WithFlushOnDisposeFalse_DiscardsRemainingItems()
    {
        // Arrange
        var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10),
            flushOnDispose: false);

        batcher.Add(1);
        batcher.Add(2);

        // Act
        batcher.Dispose();
        Thread.Sleep(50);

        // Assert
        lock (_lock)
        {
            Assert.Empty(_receivedBatches);
        }
    }

    [Fact]
    public void Add_AfterDispose_DoesNotThrow()
    {
        // Arrange
        var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 100,
            flushInterval: TimeSpan.FromSeconds(10));

        batcher.Dispose();

        // Act & Assert (should not throw)
        batcher.Add(1);
        Thread.Sleep(50);

        lock (_lock)
        {
            Assert.Empty(_receivedBatches);
        }
    }

    [Fact]
    public void MultipleBatches_AreDeliveredCorrectly()
    {
        // Arrange
        using var batcher = new EventBatcher<int>(
            OnBatchReceived,
            maxBatchSize: 5,
            flushInterval: TimeSpan.FromSeconds(10));

        // Act
        for (int i = 0; i < 5; i++) batcher.Add(i); // First batch
        Thread.Sleep(100);

        for (int i = 5; i < 10; i++) batcher.Add(i); // Second batch
        Thread.Sleep(100);

        for (int i = 10; i < 13; i++) batcher.Add(i); // Third partial batch
        batcher.Flush();
        Thread.Sleep(100);

        // Assert
        lock (_lock)
        {
            Assert.Equal(3, _receivedBatches.Count);
            Assert.Equal(5, _receivedBatches[0].Count);
            Assert.Equal(5, _receivedBatches[1].Count);
            Assert.Equal(3, _receivedBatches[2].Count);
        }
    }

    [Fact]
    public void ExceptionInHandler_DoesNotCrashBatcher()
    {
        // Arrange
        int callCount = 0;
        using var batcher = new EventBatcher<int>(
            batch =>
            {
                callCount++;
                throw new InvalidOperationException("Test exception");
            },
            maxBatchSize: 10,
            flushInterval: TimeSpan.FromMilliseconds(100));

        // Act
        for (int i = 0; i < 10; i++) batcher.Add(i);
        Thread.Sleep(200);

        // Assert - batcher should still be functional despite handler exception
        Assert.True(callCount >= 1);
    }
    #endregion
}
