namespace SilverBullet.Parallelization.Tests.Core;

/// <summary>
/// Phase 2 Test Suite - Error Handling & Edge Cases
/// Tests 11-20: Exception handling, timeouts, validation, edge cases
/// </summary>
public class ErrorHandlingTests
{
    #region Test 11: Job Exception Handling

    /// <summary>
    /// Test11: Verify that when a job throws an exception, it's properly captured and reported
    /// </summary>
    [Fact]
    public async Task Test11_JobException()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Event collectors
        var failedJobs = new System.Collections.Concurrent.ConcurrentBag<JobError<int>>();
        var succeededJobs = new System.Collections.Concurrent.ConcurrentBag<JobResult<int, int>>();

        parallelizer.JobFailed += (sender, error) => failedJobs.Add(error);
        parallelizer.JobSucceeded += (sender, result) => succeededJobs.Add(result);

        // Create a job that throws an exception
        var job = JobContainer<int, int>.Create(42, (input, ctx) =>
        {
            throw new InvalidOperationException("Test exception from job");
        });

        parallelizer.EnqueueRange(new List<JobContainer<int, int>> { job });

        // Act
        await parallelizer.StartAsync();

        // Assert - Execution completed without crashing
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);

        // Assert - Metrics reflect the failure
        Assert.Equal(1, parallelizer.Metrics.ProcessedCount);        // Assert - No successful jobs
        Assert.Empty(succeededJobs);

        // Assert - JobFailed event was fired
        Assert.Single(failedJobs);

        // Assert - Error details are correct
        var error = failedJobs.Single();
        Assert.Equal(42, error.Input);
        Assert.NotNull(error.Exception);
        Assert.IsType<InvalidOperationException>(error.Exception);
        Assert.Contains("Test exception from job", error.Exception.Message);
    }

    #endregion

    #region Test 12: Job Timeout

    /// <summary>
    /// Test12: Verify that when a job exceeds JobTimeout, it's cancelled and reported as failed
    /// </summary>
    [Fact]
    public async Task Test12_JobTimeout()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            JobTimeout = TimeSpan.FromMilliseconds(100) // Very short timeout
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Event collectors
        var failedJobs = new System.Collections.Concurrent.ConcurrentBag<JobError<int>>();
        var succeededJobs = new System.Collections.Concurrent.ConcurrentBag<JobResult<int, int>>();

        parallelizer.JobFailed += (sender, error) => failedJobs.Add(error);
        parallelizer.JobSucceeded += (sender, result) => succeededJobs.Add(result);

        // Create a job that takes longer than the timeout
        var job = JobContainer<int, int>.Create(1, (input, ctx) =>
        {
            async ValueTask<int> Work()
            {
                await Task.Delay(500, ctx.CancellationToken);
                return input * 2;
            }
            return Work();
        });

        parallelizer.EnqueueRange(new List<JobContainer<int, int>> { job });

        // Act
        await parallelizer.StartAsync();

        // Assert - Execution completed
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);

        // Assert - Job failed due to timeout
        Assert.Equal(1, parallelizer.Metrics.ProcessedCount);
        // Job should fail, not succeed
        Assert.Empty(succeededJobs);
        Assert.Single(failedJobs);

        // Assert - JobFailed event was fired
        Assert.Single(failedJobs);

        // Assert - Error is timeout-related (OperationCanceledException or JobTimeoutException)
        var error = failedJobs.Single();
        Assert.Equal(1, error.Input);
        Assert.NotNull(error.Exception);
        // Could be OperationCanceledException, TaskCanceledException, or JobTimeoutException
        Assert.True(
            error.Exception is OperationCanceledException ||
            error.Exception.GetType().Name.Contains("Timeout"),
            $"Expected timeout-related exception, got: {error.Exception.GetType().Name}");
    }

    #endregion

    #region Test 13: Mixed Success and Failure

    /// <summary>
    /// Test13: Verify correct metrics and event handling when some jobs succeed and others fail
    /// </summary>
    [Fact]
    public async Task Test13_MixedSuccessAndFailure()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Event collectors
        var failedJobs = new System.Collections.Concurrent.ConcurrentBag<JobError<int>>();
        var succeededJobs = new System.Collections.Concurrent.ConcurrentBag<JobResult<int, int>>();

        parallelizer.JobFailed += (sender, error) => failedJobs.Add(error);
        parallelizer.JobSucceeded += (sender, result) => succeededJobs.Add(result);

        var jobs = new List<JobContainer<int, int>>
        {
            JobContainer<int, int>.Create(1, (input, ctx) => ValueTask.FromResult(input * 2)), // Success
            JobContainer<int, int>.Create(2, (input, ctx) => throw new InvalidOperationException("Fail")), // Fail
            JobContainer<int, int>.Create(3, (input, ctx) => ValueTask.FromResult(input * 2)), // Success
            JobContainer<int, int>.Create(4, (input, ctx) => throw new ArgumentException("Error")), // Fail
            JobContainer<int, int>.Create(5, (input, ctx) => ValueTask.FromResult(input * 2))  // Success
        };

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - Execution completed
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);

        // Assert - Metrics are correct
        Assert.Equal(5, parallelizer.Metrics.ProcessedCount);        // Assert - Event counts match
        Assert.Equal(3, succeededJobs.Count);
        Assert.Equal(2, failedJobs.Count);

        // Assert - Successful jobs have correct results
        Assert.Contains(succeededJobs, r => r.Input == 1 && r.Output.Equals(2));
        Assert.Contains(succeededJobs, r => r.Input == 3 && r.Output.Equals(6));
        Assert.Contains(succeededJobs, r => r.Input == 5 && r.Output.Equals(10));

        // Assert - Failed jobs have correct inputs and exceptions
        Assert.Contains(failedJobs, e => e.Input == 2 && e.Exception is InvalidOperationException);
        Assert.Contains(failedJobs, e => e.Input == 4 && e.Exception is ArgumentException);
    }

    #endregion

    #region Test 14: Graceful Stop Cancels Running Jobs

    /// <summary>
    /// Test14: Verify StopAsync() gracefully cancels in-flight work and ends execution
    /// </summary>
    [Fact]
    public async Task Test14_GracefulStopCancelsJobs()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var started = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var failedJobs = new List<JobError<int>>();
        var succeededJobs = new List<JobResult<int, int>>();

        parallelizer.JobFailed += (sender, error) =>
        {
            lock (failedJobs) failedJobs.Add(error);
        };
        parallelizer.JobSucceeded += (sender, result) =>
        {
            lock (succeededJobs) succeededJobs.Add(result);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                started.TrySetResult(true);
                await Task.Delay(5000, ctx.CancellationToken); // long-running; ends only on cancellation
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - start without awaiting (StartAsync blocks until completion)
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        // Wait until at least one job has begun
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        // Request a graceful stop
        await parallelizer.StopAsync();

        var finished = await Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        // Assert - execution ended within the deadline
        Assert.Same(runTask, finished);

        // Assert - not all jobs completed (stopped early)
        Assert.True(parallelizer.Metrics.ProcessedCount < 20,
            $"Expected early termination but processed {parallelizer.Metrics.ProcessedCount} of 20 jobs");

        // Assert - status is a terminal/non-running state
        Assert.NotEqual(ParallelizerStatus.Running, parallelizer.State.Status);
    }

    #endregion

    #region Test 15: Hard Abort

    /// <summary>
    /// Test15: Verify AbortAsync() forcefully terminates execution immediately
    /// </summary>
    [Fact]
    public async Task Test15_HardAbort()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var started = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                started.TrySetResult(true);
                await Task.Delay(5000, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        // Wait for first job to start
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        // Hard abort
        await parallelizer.AbortAsync();

        var finished = await Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));

        // Assert - execution ended quickly (within 2 seconds)
        Assert.Same(runTask, finished);

        // Assert - not all jobs processed
        Assert.True(parallelizer.Metrics.ProcessedCount < 20,
            $"Expected abort to stop early but processed {parallelizer.Metrics.ProcessedCount} of 20 jobs");

        // Assert - status reflects termination
        Assert.NotEqual(ParallelizerStatus.Running, parallelizer.State.Status);
    }

    #endregion

    #region Test 16: Multiple Jobs With Exceptions

    /// <summary>
    /// Test16: Verify that when multiple jobs throw exceptions, all are captured correctly
    /// </summary>
    [Fact]
    public async Task Test16_MultipleJobsWithExceptions()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 3
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var failedJobs = new List<JobError<int>>();
        parallelizer.JobFailed += (sender, error) =>
        {
            lock (failedJobs) failedJobs.Add(error);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                throw new InvalidOperationException($"Exception from job {input}");
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - All jobs failed
        Assert.Equal(10, parallelizer.Metrics.ProcessedCount);        // Assert - All failures captured
        Assert.Equal(10, failedJobs.Count);

        // Assert - Each exception has correct input
        for (int i = 0; i < 10; i++)
        {
            Assert.Contains(failedJobs, e => e.Input == i && e.Exception is InvalidOperationException);
        }
    }

    #endregion

    #region Test 17: Invalid DOP Change

    /// <summary>
    /// Test17: Verify that attempting to set DOP outside valid range is handled correctly
    /// </summary>
    [Fact]
    public async Task Test17_InvalidDOPChange()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Act & Assert - Try to set DOP to 0 (invalid)
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
        {
            await parallelizer.ChangeDegreeOfParallelismAsync(0);
        });

        // Act & Assert - Try to set DOP above max (invalid)
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
        {
            await parallelizer.ChangeDegreeOfParallelismAsync(20); // Max is 10
        });

        // Act & Assert - Try to set negative DOP (invalid)
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
        {
            await parallelizer.ChangeDegreeOfParallelismAsync(-5);
        });

        // Act - Valid DOP change should succeed
        await parallelizer.ChangeDegreeOfParallelismAsync(5);

        // Assert - DOP changed successfully
        Assert.Equal(5, parallelizer.State.DegreeOfParallelism);
    }

    #endregion

    #region Test 18: Large Job Count

    /// <summary>
    /// Test18: Stress test with a large number of jobs (1000+)
    /// </summary>
    [Fact]
    public async Task Test18_LargeJobCount()
    {
        // Arrange
        const int jobCount = 1000;
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var succeededCount = 0;
        parallelizer.JobSucceeded += (sender, result) =>
        {
            Interlocked.Increment(ref succeededCount);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < jobCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await parallelizer.StartAsync();
        sw.Stop();

        // Assert - All jobs processed
        Assert.Equal(jobCount, parallelizer.Metrics.ProcessedCount);
        // Note: Custom metrics require explicit IResultEvaluator to auto-populate
        Assert.Equal(jobCount, succeededCount);

        // Assert - Completed in reasonable time (< 5 seconds for 1000 simple jobs)
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5),
            $"Expected completion in < 5s but took {sw.Elapsed.TotalSeconds:F2}s");

        // Assert - Status is completed
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 19: Empty Job Workload Validation

    /// <summary>
    /// Test19: Verify handling of jobs with null workload function
    /// </summary>
    [Fact]
    public void Test19_NullWorkloadValidation()
    {
        // Act & Assert - Creating job with null workload should throw
        Assert.Throws<ArgumentNullException>(() =>
        {
            var job = JobContainer<int, int>.Create(42, null!);
        });
    }

    #endregion

    #region Test 20: Zero DOP Configuration

    /// <summary>
    /// Test20: Verify that creating parallelizer with DOP=0 is rejected
    /// </summary>
    [Fact]
    public void Test20_ZeroDOPConfiguration()
    {
        // Act & Assert - DOP=0 should throw
        Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            var options = new ChannelParallelizerOptions
            {
                MaxDegreeOfParallelism = 0
            };
            var parallelizer = new BatchParallelizer<int, int>(options);
        });
    }

    #endregion
}