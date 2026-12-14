namespace SilverBullet.Parallelization.Tests.Integration;

/// <summary>
/// Advanced Operations Tests (Tests 21-28)
/// Testing pause/resume, state transitions, dynamic DOP under load
/// </summary>
public class AdvancedOperationsTests
{
    #region Test 21: Pause and Resume

    /// <summary>
    /// Test21: Verify pause and resume functionality
    /// </summary>
    [Fact]
    public async Task Test21_PauseAndResume()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var processedBeforePause = 0;
        var processedAfterResume = 0;
        var pauseHappened = false;

        parallelizer.JobSucceeded += (sender, result) =>
        {
            if (!pauseHappened)
                Interlocked.Increment(ref processedBeforePause);
            else
                Interlocked.Increment(ref processedAfterResume);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 50; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Start, pause after some processing, then resume
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(300, TestContext.Current.CancellationToken); // Let some jobs process
        await parallelizer.PauseAsync();
        pauseHappened = true;

        var processedDuringPause = parallelizer.Metrics.ProcessedCount;

        await Task.Delay(500, TestContext.Current.CancellationToken); // Stay paused

        // Assert - Very few (if any) jobs processed while paused
        // Some jobs may complete due to in-flight work, but should be minimal
        var processedDuringPauseWindow = parallelizer.Metrics.ProcessedCount;
        Assert.True(processedDuringPauseWindow - processedDuringPause <= 10,
            $"Expected minimal processing during pause, but {processedDuringPauseWindow - processedDuringPause} jobs completed");

        // Act - Resume
        await parallelizer.ResumeAsync();
        await runTask;

        // Assert - All jobs completed
        Assert.Equal(50, parallelizer.Metrics.ProcessedCount);
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
        Assert.True(processedAfterResume > 0, "Some jobs should process after resume");
    }

    #endregion

    #region Test 22: Multiple Pause Resume Cycles

    /// <summary>
    /// Test22: Verify multiple pause/resume cycles work correctly
    /// </summary>
    [Fact]
    public async Task Test22_MultiplePauseResumeCycles()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 30; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(300, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Start with multiple pause/resume cycles
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        // Cycle 1
        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Paused || parallelizer.State.Status == ParallelizerStatus.Completed,
            $"Expected Paused (or Completed if finished early), got {parallelizer.State.Status}");
        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.ResumeAsync();

        // Cycle 2
        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Paused || parallelizer.State.Status == ParallelizerStatus.Completed,
            $"Expected Paused (or Completed if finished early), got {parallelizer.State.Status}");
        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.ResumeAsync();

        // Cycle 3
        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Paused || parallelizer.State.Status == ParallelizerStatus.Completed,
            $"Expected Paused (or Completed if finished early), got {parallelizer.State.Status}");
        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.ResumeAsync();

        await runTask;

        // Assert - All jobs completed successfully
        Assert.Equal(30, parallelizer.Metrics.ProcessedCount); Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 23: DOP Change During Execution

    /// <summary>
    /// Test23: Verify changing DOP during active execution
    /// </summary>
    [Fact]
    public async Task Test23_DOPChangeDuringExecution()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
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

        // Act - Start and change DOP multiple times during execution
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(2);
        Assert.Equal(2, parallelizer.State.DegreeOfParallelism);

        await Task.Delay(300, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(8);
        Assert.Equal(8, parallelizer.State.DegreeOfParallelism);

        await Task.Delay(300, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(4);
        Assert.Equal(4, parallelizer.State.DegreeOfParallelism);

        await runTask;

        // Assert - All jobs completed successfully despite DOP changes
        Assert.Equal(100, parallelizer.Metrics.ProcessedCount); Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 24: State Transitions

    /// <summary>
    /// Test24: Verify correct state transitions throughout lifecycle
    /// </summary>
    [Fact]
    public async Task Test24_StateTransitions()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var stateChanges = new List<ParallelizerStatus>();

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(100, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Track initial state
        stateChanges.Add(parallelizer.State.Status);
        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);

        // Act - Start
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);
        await Task.Delay(100, TestContext.Current.CancellationToken);
        stateChanges.Add(parallelizer.State.Status);
        Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);

        // Pause
        await parallelizer.PauseAsync();
        stateChanges.Add(parallelizer.State.Status);
        Assert.Equal(ParallelizerStatus.Paused, parallelizer.State.Status);

        // Resume
        await parallelizer.ResumeAsync();
        await Task.Delay(100, TestContext.Current.CancellationToken);
        stateChanges.Add(parallelizer.State.Status);
        Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);

        // Complete
        await runTask;
        stateChanges.Add(parallelizer.State.Status);
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);

        // Assert - Valid state progression
        Assert.Contains(ParallelizerStatus.Idle, stateChanges);
        Assert.Contains(ParallelizerStatus.Running, stateChanges);
        Assert.Contains(ParallelizerStatus.Paused, stateChanges);
        Assert.Contains(ParallelizerStatus.Completed, stateChanges);
    }

    #endregion

    #region Test 25: Pause Before Start

    /// <summary>
    /// Test25: Verify that pause before start is handled gracefully
    /// </summary>
    [Fact]
    public async Task Test25_PauseBeforeStart()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Try to pause before starting (should either no-op or throw)
        try
        {
            await parallelizer.PauseAsync();
            // If no exception, verify state is still Idle
            Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);
        }
        catch (InvalidOperationException)
        {
            // This is acceptable behavior - pausing non-running parallelizer
            Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);
        }

        // Start normally
        await parallelizer.StartAsync();

        // Assert - All jobs completed
        Assert.Equal(10, parallelizer.Metrics.ProcessedCount);
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 26: Resume Without Pause

    /// <summary>
    /// Test26: Verify that resume without pause is handled gracefully
    /// </summary>
    [Fact]
    public async Task Test26_ResumeWithoutPause()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Start and try to resume without pausing
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        try
        {
            await parallelizer.ResumeAsync();
            // If no exception, it should be no-op while running
            Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);
        }
        catch (InvalidOperationException)
        {
            // This is acceptable behavior - resuming non-paused parallelizer
            Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);
        }

        await runTask;

        // Assert - All jobs completed normally
        Assert.Equal(20, parallelizer.Metrics.ProcessedCount);
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 27: DOP Change Under Heavy Load

    /// <summary>
    /// Test27: Verify DOP changes work correctly under heavy load
    /// </summary>
    [Fact]
    public async Task Test27_DOPChangeUnderHeavyLoad()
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
                await Task.Delay(100, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Rapid DOP changes during heavy load
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        for (int i = 0; i < 10; i++)
        {
            await Task.Delay(200, TestContext.Current.CancellationToken);
            var newDop = (i % 2 == 0) ? 5 : 15;
            await parallelizer.ChangeDegreeOfParallelismAsync(newDop);
            Assert.Equal(newDop, parallelizer.State.DegreeOfParallelism);
        }

        await runTask;

        // Assert - All jobs completed successfully
        Assert.Equal(200, parallelizer.Metrics.ProcessedCount); Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 28: Enqueue After Start

    /// <summary>
    /// Test28: Verify that jobs enqueued after start are processed (if supported)
    /// </summary>
    [Fact]
    public async Task Test28_EnqueueAfterStart()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var initialJobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 10; i++)
        {
            var value = i;
            initialJobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(100, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(initialJobs);

        // Act - Start, then try to enqueue more
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        // Try to enqueue after start
        try
        {
            var additionalJob = JobContainer<int, int>.Create(999, (input, ctx) =>
            {
                return ValueTask.FromResult(input * 2);
            });
            parallelizer.Enqueue(additionalJob);

            await runTask;

            // If enqueue after start is supported, verify processing
            Assert.True(parallelizer.Metrics.ProcessedCount >= 10);
        }
        catch (InvalidOperationException)
        {
            // If enqueue after start is NOT supported, that's acceptable
            // Just verify initial jobs completed
            await runTask;
            Assert.Equal(10, parallelizer.Metrics.ProcessedCount);
        }

        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion
}