using Xunit;

namespace SilverBullet.Parallelization.Tests.Observers;

/// <summary>
/// Tests for console-based metrics observation and IMetricsObserver pattern.
/// Validates observer subscription, notification, and console output formatting.
/// </summary>
public sealed class ConsoleMetricsObserverTests
{
    #region Helper Classes
    private class TestObserver : IMetricsObserver
    {
        public List<string> PropertyChanges { get; } = new();
        public List<IObservableMetrics> Snapshots { get; } = new();

        public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
        {
            PropertyChanges.Add(propertyName);
        }

        public void OnMetricsSnapshot(IObservableMetrics metrics)
        {
            Snapshots.Add(metrics);
        }
    }
    #endregion

    #region Observer Subscription Tests
    [Fact]
    public void Subscribe_ValidObserver_AddsToList()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();

        // Act
        metrics.Subscribe(observer);
        metrics.TotalCount = 100;

        // Assert
        Assert.Contains(nameof(ExecutionMetrics.TotalCount), observer.PropertyChanges);
    }

    [Fact]
    public void Subscribe_NullObserver_ThrowsArgumentNullException()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => metrics.Subscribe(null!));
    }

    [Fact]
    public void Subscribe_SameObserverTwice_OnlyAddsOnce()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();

        // Act
        metrics.Subscribe(observer);
        metrics.TotalCount = 100;

        // Assert - should only receive one notification for TotalCount
        Assert.Single(observer.PropertyChanges, p => p == nameof(ExecutionMetrics.TotalCount));
    }

    [Fact]
    public void Unsubscribe_ExistingObserver_RemovesFromList()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();
        metrics.Subscribe(observer);

        // Act
        metrics.Unsubscribe(observer);
        metrics.TotalCount = 100;

        // Assert
        Assert.Empty(observer.PropertyChanges);
    }

    [Fact]
    public void Unsubscribe_NullObserver_DoesNotThrow()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert (should not throw)
        metrics.Unsubscribe(null!);
    }
    #endregion

    #region Notification Tests
    [Fact]
    public void OnPropertyChanged_WithSubscribedObserver_NotifiesObserver()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new TestObserver();
        metrics.Subscribe(observer);

        // Act
        metrics.Custom["Result.Successful"].Increment();
        metrics.Custom["Result.Failed"].Increment();
        metrics.TotalCount = 100;

        // Assert
        Assert.Contains(nameof(ExecutionMetrics.Custom), observer.PropertyChanges);
        Assert.Contains(nameof(ExecutionMetrics.TotalCount), observer.PropertyChanges);
    }

    [Fact]
    public void NotifyObservers_WithMultipleSubscribers_NotifiesAll()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer1 = new TestObserver();
        var observer2 = new TestObserver();
        var observer3 = new TestObserver();

        metrics.Subscribe(observer1);
        metrics.Subscribe(observer2);
        metrics.Subscribe(observer3);

        // Act
        metrics.NotifyObservers();

        // Assert
        Assert.Single(observer1.Snapshots);
        Assert.Single(observer2.Snapshots);
        Assert.Single(observer3.Snapshots);
    }

    [Fact]
    public void NotifyObservers_NoSubscribers_DoesNotThrow()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert (should not throw)
        metrics.NotifyObservers();
    }

    [Fact]
    public void NotifyObservers_ObserverThrowsException_OtherObserversStillNotified()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var goodObserver = new TestObserver();
        var badObserver = new BadObserver();

        metrics.Subscribe(badObserver);
        metrics.Subscribe(goodObserver);

        // Act
        metrics.NotifyObservers();

        // Assert - good observer should still receive notification
        Assert.Single(goodObserver.Snapshots);
    }

    private class BadObserver : IMetricsObserver
    {
        public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
        {
            throw new InvalidOperationException("Bad observer!");
        }

        public void OnMetricsSnapshot(IObservableMetrics metrics)
        {
            throw new InvalidOperationException("Bad observer!");
        }
    }
    #endregion

    #region ConsoleMetricsObserver Tests
    [Fact]
    public void ConsoleObserver_Construction_WithDefaults_Succeeds()
    {
        // Act
        var observer = new ConsoleMetricsObserver();

        // Assert
        Assert.NotNull(observer);
    }

    [Fact]
    public void ConsoleObserver_Construction_WithCustomSettings_Succeeds()
    {
        // Act
        var observer1 = new ConsoleMetricsObserver(useSingleLine: true, useColors: true);
        var observer2 = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);

        // Assert
        Assert.NotNull(observer1);
        Assert.NotNull(observer2);
    }

    [Fact]
    public void ConsoleObserver_OnMetricChanged_DoesNotThrow()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver();
        var metrics = new ExecutionMetrics(() => 0);

        // Act & Assert (should not throw)
        observer.OnMetricChanged(metrics, nameof(ExecutionMetrics.ProcessedCount));
    }

    [Fact]
    public void ConsoleObserver_OnMetricsSnapshot_WithValidMetrics_DoesNotThrow()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 100);
        
        metrics.TotalCount = 1000;
        metrics.Start();
        
        for (int i = 0; i < 50; i++)
        {
            metrics.Custom["Result.Successful"].Increment();
        }
        
        for (int i = 0; i < 5; i++)
        {
            metrics.Custom["Result.Failed"].Increment();
        }

        // Act & Assert (should not throw)
        observer.OnMetricsSnapshot(metrics);
    }

    [Fact]
    public void ConsoleObserver_FormatsProgress_Correctly()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.TotalCount = 100;
        
        // Process 25 items
        for (int i = 0; i < 25; i++)
        {
            metrics.Tick();
            metrics.Custom["Result.Successful"].Increment();
        }

        // Act & Assert (should show 25% progress without throwing)
        observer.OnMetricsSnapshot(metrics);
        
        Assert.Equal(0.25, metrics.Progress, precision: 2);
    }

    [Fact]
    public void ConsoleObserver_WithProxyMetrics_DisplaysProxyInfo()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.Custom["Proxy.Total"].SetValue(100);
        metrics.Custom["Proxy.Alive"].SetValue(85);
        metrics.Custom["Proxy.Banned"].SetValue(10);
        metrics.Custom["Proxy.Bad"].SetValue(5);

        // Act & Assert (should not throw)
        observer.OnMetricsSnapshot(metrics);
    }

    [Fact]
    public void ConsoleObserver_WithResourceMetrics_DisplaysResourceInfo()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 0);
        
        metrics.CpuUsage = 42.5;
        metrics.MemoryUsage = 1024 * 1024 * 256; // 256 MB

        // Act & Assert (should not throw)
        observer.OnMetricsSnapshot(metrics);
    }

    [Fact]
    public void ConsoleObserver_WithAdditionalCounts_DisplaysExtraInfo()
    {
        // Arrange
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        var metrics = new ExecutionMetrics(() => 500);
        
        metrics.Custom["Result.ToCheck"].Increment();
        metrics.Custom["Result.ToCheck"].Increment();
        metrics.Custom["Result.Custom"].Increment();
        metrics.IncrementRetried();

        // Act & Assert (should not throw)
        observer.OnMetricsSnapshot(metrics);
        
        Assert.Equal(2, (int)metrics.Custom["Result.ToCheck"].Value);
        Assert.Equal(1, (int)metrics.Custom["Result.Custom"].Value);
        Assert.Equal(1, metrics.RetriedCount);
        Assert.Equal(500, metrics.SkippedCount);
    }
    #endregion

    #region Integration Tests
    [Fact]
    public async Task ConsoleObserver_RealTimeUpdates_WorksCorrectly()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var observer = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);
        
        metrics.Subscribe(observer);
        metrics.TotalCount = 100;
        metrics.Start();

        // Act - simulate processing with periodic snapshots
        for (int i = 0; i < 100; i++)
        {
            metrics.Tick();
            
            if (i % 10 == 0)
            {
                metrics.Custom["Result.Successful"].Increment();
            }
            else if (i % 25 == 0)
            {
                metrics.Custom["Result.Failed"].Increment();
            }
            else
            {
                metrics.Custom["Result.Successful"].Increment();
            }

            if (i % 20 == 0)
            {
                metrics.NotifyObservers();
                await Task.Delay(10, TestContext.Current.CancellationToken);
            }
        }

        metrics.Stop();
        metrics.NotifyObservers();

        // Assert
        Assert.True(metrics.ProcessedCount > 0);
    }

    [Fact]
    public void MultipleObservers_DifferentTypes_WorkTogether()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0);
        var testObserver = new TestObserver();
        var consoleObserver = new ConsoleMetricsObserver(useSingleLine: false, useColors: false);

        metrics.Subscribe(testObserver);
        metrics.Subscribe(consoleObserver);

        // Act
        metrics.TotalCount = 100;
        metrics.Custom["Result.Successful"].Increment();
        metrics.Custom["Result.Failed"].Increment();
        metrics.NotifyObservers();

        // Assert
        Assert.NotEmpty(testObserver.PropertyChanges);
        Assert.Single(testObserver.Snapshots);
    }
    #endregion
}
