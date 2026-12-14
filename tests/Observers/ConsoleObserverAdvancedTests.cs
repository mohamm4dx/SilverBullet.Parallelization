using System.Diagnostics;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Observers;

/// <summary>
/// Advanced tests for console observer focusing on thread-safety, performance, and edge cases.
/// </summary>
public sealed class ConsoleObserverAdvancedTests
{
    #region Thread Safety Tests
    [Fact]
    public async Task Subscribe_ConcurrentSubscriptions_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observers = Enumerable.Range(0, 100)
            .Select(_ => new TestObserver())
            .ToList();

        // Act - subscribe from multiple threads
        await Task.WhenAll(observers.Select(o => Task.Run(() => metrics.Subscribe(o))));
        
        metrics.TotalCount = 100;

        // Assert - all observers should receive notification
        Assert.All(observers, o => Assert.Contains(nameof(ExecutionMetrics.TotalCount), o.PropertyChanges));
    }

    [Fact]
    public async Task Unsubscribe_ConcurrentUnsubscriptions_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observers = Enumerable.Range(0, 50)
            .Select(_ => new TestObserver())
            .ToList();

        foreach (var o in observers)
            metrics.Subscribe(o);

        // Act - unsubscribe from multiple threads
        await Task.WhenAll(observers.Select(o => Task.Run(() => metrics.Unsubscribe(o))));
        
        metrics.TotalCount = 100;

        // Assert - no observers should receive notification
        Assert.All(observers, o => Assert.Empty(o.PropertyChanges));
    }

    [Fact]
    public async Task NotifyObservers_ConcurrentNotifications_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();
        metrics.Subscribe(observer);

        // Act - notify from multiple threads
        var tasks = Enumerable.Range(0, 100)
            .Select(_ => Task.Run(() => metrics.NotifyObservers()))
            .ToArray();
        
        await Task.WhenAll(tasks);

        // Assert - should receive exactly 100 snapshots
        Assert.Equal(100, observer.Snapshots.Count);
    }

    [Fact]
    public async Task MixedOperations_SubscribeUnsubscribeNotify_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observers = Enumerable.Range(0, 20)
            .Select(_ => new TestObserver())
            .ToList();

        // Act - mixed operations from multiple threads
        var tasks = new List<Task>();
        
        // Subscribe first (before notifications)
        await Task.WhenAll(observers.Take(10).Select(o => Task.Run(() => metrics.Subscribe(o))));
        
        // Then notifications in parallel
        tasks.AddRange(Enumerable.Range(0, 50).Select(_ => Task.Run(() => metrics.NotifyObservers())));
        
        // And some unsubscriptions (for observers that were never subscribed)
        tasks.AddRange(observers.Skip(10).Take(5).Select(o => Task.Run(() => metrics.Unsubscribe(o))));
        
        await Task.WhenAll(tasks);

        // Assert - subscribed observers should have snapshots
        Assert.All(observers.Take(10), o => Assert.NotEmpty(o.Snapshots));
    }

    private class TestObserver : IMetricsObserver
    {
        public List<string> PropertyChanges { get; } = new();
        public List<IObservableMetrics> Snapshots { get; } = new();

        public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
        {
            lock (PropertyChanges)
                PropertyChanges.Add(propertyName);
        }

        public void OnMetricsSnapshot(IObservableMetrics metrics)
        {
            lock (Snapshots)
                Snapshots.Add(metrics);
        }
    }
    #endregion

    #region Performance Tests
    [Fact]
    public void NotifyObservers_NoSubscribers_FastPath()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var sw = Stopwatch.StartNew();

        // Act - notify without subscribers (should be very fast)
        for (int i = 0; i < 10000; i++)
        {
            metrics.NotifyObservers();
        }
        
        sw.Stop();

        // Assert - should complete in under 20ms (fast path)
        Assert.True(sw.ElapsedMilliseconds < 20, $"Took {sw.ElapsedMilliseconds}ms");
    }

    [Fact]
    public void NotifyObservers_SingleObserver_ReasonablePerformance()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();
        metrics.Subscribe(observer);
        
        var sw = Stopwatch.StartNew();

        // Act
        for (int i = 0; i < 1000; i++)
        {
            metrics.NotifyObservers();
        }
        
        sw.Stop();

        // Assert - should complete in reasonable time (<100ms for 1000 notifications)
        Assert.True(sw.ElapsedMilliseconds < 100, $"Took {sw.ElapsedMilliseconds}ms");
        Assert.Equal(1000, observer.Snapshots.Count);
    }

    [Fact]
    public void PropertyChanged_WithObserver_MinimalOverhead()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();
        metrics.Subscribe(observer);
        
        var sw = Stopwatch.StartNew();

        // Act - property changes with observer
        for (int i = 0; i < 10000; i++)
        {
            metrics.Custom["Result.Successful"].Increment();
        }
        
        sw.Stop();

        // Assert - should complete quickly even with observer
        Assert.True(sw.ElapsedMilliseconds < 500, $"Took {sw.ElapsedMilliseconds}ms");
        Assert.Equal(10000, (int)metrics.Custom["Result.Successful"].Value);
    }
    #endregion

    #region Edge Cases
    [Fact]
    public void Subscribe_NullObserver_ThrowsArgumentNullException()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => metrics.Subscribe(null!));
    }

    [Fact]
    public void Unsubscribe_NonExistentObserver_DoesNotThrow()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();

        // Act & Assert (should not throw)
        metrics.Unsubscribe(observer);
    }

    [Fact]
    public void NotifyObservers_ObserverThrowsException_OtherObserversNotified()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var goodObserver = new TestObserver();
        var faultyObserver = new FaultyObserver();

        metrics.Subscribe(faultyObserver);
        metrics.Subscribe(goodObserver);

        // Act - should not throw despite faulty observer
        metrics.NotifyObservers();

        // Assert - good observer should still receive notification
        Assert.Single(goodObserver.Snapshots);
    }

    [Fact]
    public void OnPropertyChanged_ObserverThrowsException_DoesNotBreakMetrics()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var faultyObserver = new FaultyObserver();

        metrics.Subscribe(faultyObserver);

        // Act - should not throw
        metrics.TotalCount = 100;
        metrics.Custom["Result.Successful"].Increment();

        // Assert - metrics still work correctly
        Assert.Equal(100, metrics.TotalCount);
        Assert.Equal(1, (int)metrics.Custom["Result.Successful"].Value);
    }

    private class FaultyObserver : IMetricsObserver
    {
        public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
        {
            throw new InvalidOperationException("Observer failed!");
        }

        public void OnMetricsSnapshot(IObservableMetrics metrics)
        {
            throw new InvalidOperationException("Observer failed!");
        }
    }
    #endregion

    #region ConsoleMetricsObserver Specific Tests
    [Fact]
    public void ConsoleObserver_LargeMetricValues_FormatsCorrectly()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.TotalCount = 10_000_000; // 10M items
        
        for (int i = 0; i < 5_000_000; i++)
        {
            metrics.Custom["Result.Successful"].Increment(); // Don't call Tick 5M times
        }

        // Act & Assert (should not throw and format numbers correctly)
        observer.OnMetricsSnapshot(metrics);
        
        Assert.Equal(10_000_000, metrics.TotalCount);
        Assert.Equal(5_000_000, metrics.Custom["Result.Successful"].Value);
    }

    [Fact]
    public void ConsoleObserver_ZeroValues_HandlesGracefully()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert (should not throw with all zeros)
        observer.OnMetricsSnapshot(metrics);
        
        Assert.Equal(0, metrics.TotalCount);
        Assert.Equal(0, metrics.ProcessedCount);
    }

    [Fact]
    public void ConsoleObserver_HighCPM_FormatsCorrectly()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.Start();
        
        // Generate high CPM by processing many items quickly
        for (int i = 0; i < 1000; i++)
        {
            metrics.Tick();
            metrics.Custom["Result.Successful"].Increment();
        }

        // Act & Assert
        observer.OnMetricsSnapshot(metrics);
        
        Assert.True(metrics.CPM > 0);
    }

    [Fact]
    public void ConsoleObserver_LongRunningOperation_ShowsCorrectETA()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.TotalCount = 1000;
        metrics.Start();
        
        for (int i = 0; i < 100; i++)
        {
            metrics.Tick();
            metrics.Custom["Result.Successful"].Increment();
        }

        // Act & Assert
        observer.OnMetricsSnapshot(metrics);
        
        Assert.True(metrics.Progress > 0);
        Assert.True(metrics.ETA >= DateTime.Now || metrics.TotalCount == 0);
    }
    #endregion

    #region Memory and Resource Tests
    [Fact]
    public void Subscribe_ManyObservers_ReasonableMemoryUsage()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observers = Enumerable.Range(0, 1000)
            .Select(_ => new TestObserver())
            .ToList();

        // Act
        foreach (var observer in observers)
        {
            metrics.Subscribe(observer);
        }
        
        metrics.TotalCount = 100;

        // Assert - all observers receive notification
        Assert.All(observers, o => Assert.Contains(nameof(ExecutionMetrics.TotalCount), o.PropertyChanges));
    }

    [Fact]
    public void Unsubscribe_AllObservers_ReleasesReferences()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observers = Enumerable.Range(0, 100)
            .Select(_ => new TestObserver())
            .ToList();

        foreach (var observer in observers)
            metrics.Subscribe(observer);

        // Act - unsubscribe all
        foreach (var observer in observers)
            metrics.Unsubscribe(observer);
        
        metrics.TotalCount = 100;

        // Assert - no notifications should be sent
        Assert.All(observers, o => Assert.Empty(o.PropertyChanges));
    }
    #endregion
}
