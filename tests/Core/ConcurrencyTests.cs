namespace SilverBullet.Parallelization.Tests.Core;

/// <summary>
/// Concurrency and Thread Safety Tests (Tests 29-34)
/// Testing parallel execution, race conditions, thread safety
/// </summary>
public class ConcurrencyTests
{
    #region Test 29: Concurrent Event Handlers

    /// <summary>
    /// Test29: Verify thread-safe event handler execution
    /// </summary>
    [Fact]
    public async Task Test29_ConcurrentEventHandlers()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var results = new List<int>();
        var lockObj = new object();

        parallelizer.JobSucceeded += (sender, result) =>
        {
            lock (lockObj)
            {
                results.Add(result.Output);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - All results collected without race conditions
        Assert.Equal(100, results.Count);
        Assert.Equal(100, results.Distinct().Count()); // No duplicates
        
        // Verify all expected values present
        for (int i = 0; i < 100; i++)
        {
            Assert.Contains(i * 2, results);
        }
    }

    #endregion

    #region Test 30: Parallel Metric Updates

    /// <summary>
    /// Test30: Verify metrics are updated thread-safely
    /// </summary>
    [Fact]
    public async Task Test30_ParallelMetricUpdates()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 20
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 500; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10); // Small delay to increase concurrency
                if (input % 10 == 0)
                    throw new InvalidOperationException("Planned failure");
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - Metrics consistency
        Assert.Equal(500, parallelizer.Metrics.ProcessedCount);
        // Note: Custom metrics require explicit IResultEvaluator to auto-populate
        // Verify processing completed
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 31: State Access During Execution

    /// <summary>
    /// Test31: Verify state can be safely accessed during execution
    /// </summary>
    [Fact]
    public async Task Test31_StateAccessDuringExecution()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 8
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Access state multiple times during execution
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);
        
        var stateSnapshots = new List<(ParallelizerStatus status, int dop, int processed)>();
        
        for (int i = 0; i < 20; i++)
        {
            await Task.Delay(100, TestContext.Current.CancellationToken);
            try
            {
                stateSnapshots.Add((
                    parallelizer.State.Status,
                    parallelizer.State.DegreeOfParallelism,
                    parallelizer.Metrics.ProcessedCount
                ));
            }
            catch
            {
                // State access should never throw
                Assert.Fail("State access threw exception during execution");
            }
        }

        await runTask;

        // Assert - All state accesses succeeded
        Assert.True(stateSnapshots.Count > 0);
        
        // Verify processed count increased monotonically
        for (int i = 1; i < stateSnapshots.Count; i++)
        {
            Assert.True(stateSnapshots[i].processed >= stateSnapshots[i - 1].processed);
        }
    }

    #endregion

    #region Test 32: Concurrent DOP Changes

    /// <summary>
    /// Test32: Verify multiple concurrent DOP change requests are handled safely
    /// </summary>
    [Fact]
    public async Task Test32_ConcurrentDOPChanges()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 20
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 200; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Issue multiple concurrent DOP changes
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);
        
        var dopChangeTasks = new List<Task>();
        for (int i = 0; i < 10; i++)
        {
            var newDop = (i % 3) + 2; // Values: 2, 3, 4, 2, 3, 4, ...
            dopChangeTasks.Add(Task.Run(async () =>
            {
                await Task.Delay(100 + (i * 50), TestContext.Current.CancellationToken);
                await parallelizer.ChangeDegreeOfParallelismAsync(newDop);
            }, TestContext.Current.CancellationToken));
        }

        await Task.WhenAll(dopChangeTasks);
        await runTask;

        // Assert - All jobs completed successfully despite concurrent DOP changes
        Assert.Equal(200, parallelizer.Metrics.ProcessedCount);
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
        
        // Final DOP should be valid
        Assert.InRange(parallelizer.State.DegreeOfParallelism, 1, 20);
    }

    #endregion

    #region Test 33: Shared Resource Access

    /// <summary>
    /// Test33: Verify jobs can safely access shared resources with proper locking
    /// </summary>
    [Fact]
    public async Task Test33_SharedResourceAccess()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var sharedCounter = 0;
        var sharedLock = new object();

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                // Simulate shared resource access with proper locking
                lock (sharedLock)
                {
                    sharedCounter++;
                }
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - Shared counter incremented correctly without race conditions
        Assert.Equal(100, sharedCounter);
        Assert.Equal(100, parallelizer.Metrics.ProcessedCount);
    }

    #endregion

    #region Test 34: High Concurrency Stress Test

    /// <summary>
    /// Test34: Stress test with maximum concurrency
    /// </summary>
    [Fact]
    public async Task Test34_HighConcurrencyStressTest()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 50 // High concurrency
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var results = new System.Collections.Concurrent.ConcurrentBag<int>();

        parallelizer.JobSucceeded += (sender, result) =>
        {
            results.Add(result.Output);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 1000; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await parallelizer.StartAsync();
        sw.Stop();

        // Assert - All jobs completed
        Assert.Equal(1000, parallelizer.Metrics.ProcessedCount);
        Assert.Equal(1000, results.Count);
        
        // Assert - No duplicates (thread safety)
        Assert.Equal(1000, results.Distinct().Count());
        
        // Assert - Completed in reasonable time
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(15), 
            $"Expected completion in < 15s but took {sw.Elapsed.TotalSeconds:F2}s");
    }

    #endregion
}