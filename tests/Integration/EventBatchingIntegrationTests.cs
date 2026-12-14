namespace SilverBullet.Parallelization.Tests.Integration;

/// <summary>
/// Integration tests for event batching functionality in ParallelizerBase.
/// Validates that batched events reduce allocation overhead and are delivered correctly.
/// </summary>
public sealed class EventBatchingIntegrationTests
{
    #region Helper Fields
    private readonly List<JobSucceededBatchEventArgs<int, int>> _succeededBatches = new();
    private readonly List<JobFailedBatchEventArgs<int>> _failedBatches = new();
    private readonly List<ProgressChangedBatchEventArgs> _progressBatches = new();
    private readonly object _lock = new();
    #endregion

    #region Tests
    [Fact]
    public async Task ChannelParallelizer_WithEventBatching_DeliversBatchedSuccesses()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 50,
                FlushInterval = TimeSpan.FromMilliseconds(100)
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        parallelizer.JobSucceededBatch += (sender, args) =>
        {
            lock (_lock)
            {
                _succeededBatches.Add(args);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 200; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                return input * 2;
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken); // Allow final flush

        // Assert
        lock (_lock)
        {
            Assert.NotEmpty(_succeededBatches);
            var totalResults = _succeededBatches.SelectMany(b => b.Results).Count();
            Assert.Equal(200, totalResults);
        }
    }

    [Fact]
    public async Task ChannelParallelizer_WithEventBatching_DeliversBatchedFailures()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 10,
                FlushInterval = TimeSpan.FromMilliseconds(100)
            },
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 0 // No retries to ensure immediate failures
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        parallelizer.JobFailedBatch += (sender, args) =>
        {
            lock (_lock)
            {
                _failedBatches.Add(args);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 50; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                throw new InvalidOperationException($"Error {input}");
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken); // Allow final flush

        // Assert
        lock (_lock)
        {
            Assert.NotEmpty(_failedBatches);
            var totalErrors = _failedBatches.SelectMany(b => b.Errors).Count();
            Assert.Equal(50, totalErrors);
        }
    }

    [Fact]
    public async Task ChannelParallelizer_WithEventBatching_DeliversBatchedProgress()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 20,
                FlushInterval = TimeSpan.FromMilliseconds(50)
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        Console.WriteLine("TEST: Attaching ProgressChangedBatch event handler...");
        var eventFired = false;
        parallelizer.ProgressChangedBatch += (sender, args) =>
        {
            eventFired = true;
            Console.WriteLine($"Progress batch received: {args.ProgressUpdates.Count} updates");
            lock (_lock)
            {
                _progressBatches.Add(args);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                return input * 2;
            }));
        }

        // Act
        Console.WriteLine("TEST: Enqueueing 100 jobs...");
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        Console.WriteLine("TEST: Starting parallelizer...");
        await parallelizer.StartAsync();
        Console.WriteLine("TEST: Waiting for completion...");
        await parallelizer.WaitCompletionAsync();
        Console.WriteLine("TEST: Waiting 200ms for final flush...");
        await Task.Delay(200, TestContext.Current.CancellationToken); // Allow final flush

        // Assert
        Console.WriteLine($"TEST: Event fired={eventFired}");
        lock (_lock)
        {
            Console.WriteLine($"Progress batches collected: {_progressBatches.Count}");
            if (!eventFired)
            {
                throw new Exception("ProgressChangedBatch event was never fired!");
            }
            Assert.NotEmpty(_progressBatches);
            var lastBatch = _progressBatches.Last();
            Assert.NotNull(lastBatch.Latest);
            Assert.Equal(100, lastBatch.Latest.SuccessfulJobs);
        }
    }

    [Fact]
    public async Task ChannelParallelizer_WithoutEventBatching_UsesTraditionalEvents()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = null // Explicitly disable batching
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        int individualSuccessCount = 0;
        int batchSuccessCount = 0;

        parallelizer.JobSucceeded += (sender, args) =>
        {
            Interlocked.Increment(ref individualSuccessCount);
        };

        parallelizer.JobSucceededBatch += (sender, args) =>
        {
            Interlocked.Increment(ref batchSuccessCount);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                return input * 2;
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(100, TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(100, individualSuccessCount);
        Assert.Equal(0, batchSuccessCount); // No batch events when batching is disabled
    }

    [Fact]
    public async Task ChannelParallelizer_WithEventBatching_ReducesEventInvocations()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 50,
                FlushInterval = TimeSpan.FromMilliseconds(100)
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        int batchInvocationCount = 0;

        parallelizer.JobSucceededBatch += (sender, args) =>
        {
            Interlocked.Increment(ref batchInvocationCount);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 500; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                return input * 2;
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken);

        // Assert - should be significantly less than 500 invocations
        Assert.True(batchInvocationCount < 50, $"Expected fewer than 50 batch invocations, got {batchInvocationCount}");
        Assert.True(batchInvocationCount >= 1, "Expected at least 1 batch invocation");
    }

    [Fact]
    public async Task ChannelParallelizer_WithEventBatching_MixedSuccessAndFailure()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 25,
                FlushInterval = TimeSpan.FromMilliseconds(100)
            },
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 0
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        parallelizer.JobSucceededBatch += (sender, args) =>
        {
            lock (_lock)
            {
                _succeededBatches.Add(args);
            }
        };

        parallelizer.JobFailedBatch += (sender, args) =>
        {
            lock (_lock)
            {
                _failedBatches.Add(args);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                if (input % 3 == 0) throw new InvalidOperationException($"Error {input}");
                return input * 2;
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken);

        // Assert
        lock (_lock)
        {
            var totalSuccess = _succeededBatches.SelectMany(b => b.Results).Count();
            var totalFailures = _failedBatches.SelectMany(b => b.Errors).Count();

            Assert.True(totalSuccess > 0);
            Assert.True(totalFailures > 0);
            Assert.Equal(100, totalSuccess + totalFailures);
        }
    }

    [Fact]
    public async Task ChannelParallelizer_WithSmallBatchSize_FlushesFrequently()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            EventBatching = new EventBatchingOptions
            {
                MaxBatchSize = 30,
                FlushInterval = TimeSpan.FromMilliseconds(100)
            }
        };

        using var parallelizer = new ChannelParallelizer<int, int>(options);

        parallelizer.JobSucceededBatch += (sender, args) =>
        {
            lock (_lock)
            {
                _succeededBatches.Add(args);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 150; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(1, ctx.CancellationToken);
                return input * 2;
            }));
        }

        // Act
        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();
        await parallelizer.WaitCompletionAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken);

        // Assert
        lock (_lock)
        {
            Assert.NotEmpty(_succeededBatches);
            var totalResults = _succeededBatches.SelectMany(b => b.Results).Count();
            Assert.Equal(150, totalResults);
        }
    }

    [Fact]
    public void EventBatchingOptions_Validate_ThrowsOnInvalidMaxBatchSize()
    {
        // Arrange
        var options = new EventBatchingOptions
        {
            MaxBatchSize = 0,
            FlushInterval = TimeSpan.FromMilliseconds(100)
        };

        // Act & Assert
        Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());
    }

    [Fact]
    public void EventBatchingOptions_Validate_ThrowsOnInvalidFlushInterval()
    {
        // Arrange
        var options = new EventBatchingOptions
        {
            MaxBatchSize = 10,
            FlushInterval = TimeSpan.Zero
        };

        // Act & Assert
        Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());
    }

    [Fact]
    public void EventBatchingOptions_DefaultValues_AreReasonable()
    {
        // Arrange & Act
        var options = new EventBatchingOptions();

        // Assert
        Assert.Equal(100, options.MaxBatchSize);
        Assert.Equal(TimeSpan.FromMilliseconds(50), options.FlushInterval);
        Assert.True(options.FlushOnDispose);
    }
    #endregion
}
