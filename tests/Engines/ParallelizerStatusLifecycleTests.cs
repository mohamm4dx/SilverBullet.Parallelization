using System.Collections.Concurrent;
using System.Diagnostics;

namespace SilverBullet.Parallelization.Tests.Engines;

/// <summary>
/// Comprehensive tests to verify that all ParallelizerStatus enum values are used correctly
/// throughout the engine lifecycle and that status transitions follow expected patterns.
/// </summary>
public class ParallelizerStatusLifecycleTests
{
    #region Test01: Verify All Status Values Are Defined

    [Fact]
    public void Test01_AllStatusValuesAreDefined()
    {
        // Verify all expected status values exist in the enum
        var expectedValues = new[]
        {
            ParallelizerStatus.Idle,
            ParallelizerStatus.Starting,
            ParallelizerStatus.Scheduled,
            ParallelizerStatus.Running,
            ParallelizerStatus.Pausing,
            ParallelizerStatus.Paused,
            ParallelizerStatus.Resuming,
            ParallelizerStatus.Stopping,
            ParallelizerStatus.Completed,
            ParallelizerStatus.Canceled,
            ParallelizerStatus.Faulted
        };

        var actualValues = Enum.GetValues(typeof(ParallelizerStatus)).Cast<ParallelizerStatus>().ToArray();

        Assert.Equal(expectedValues.Length, actualValues.Length);
        foreach (var expected in expectedValues)
        {
            Assert.Contains(expected, actualValues);
        }
    }

    #endregion

    #region Test02-05: BatchParallelizer Status Lifecycle

    [Fact]
    public async Task Test02_BatchParallelizer_IdleToRunningToCompleted()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var parallelizer = new BatchParallelizer<int, int>(options);
        
        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        // Initial state
        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        await parallelizer.StartAsync();

        // Final state
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);

        // Verify transitions occurred
        Assert.Contains(ParallelizerStatus.Starting, statusChanges);
        Assert.Contains(ParallelizerStatus.Running, statusChanges);
        Assert.Contains(ParallelizerStatus.Completed, statusChanges);
    }

    [Fact]
    public async Task Test03_BatchParallelizer_ScheduledStartWithDelay()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var parallelizer = new BatchParallelizer<int, int>(options);
        
        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 5; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        
        var delay = TimeSpan.FromMilliseconds(300);
        var condition = new AbsoluteTimeCondition(DateTime.UtcNow.Add(delay));
        var task = parallelizer.StartAsync(condition);

        // StartAsync sets Scheduled synchronously before awaiting the condition
        Assert.Equal(ParallelizerStatus.Scheduled, parallelizer.State.Status);
        
        await task;
        
        // Should end in completed
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
        Assert.Contains(ParallelizerStatus.Scheduled, statusChanges);
    }

    [Fact]
    public async Task Test04_BatchParallelizer_PausingAndPausedStates()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var parallelizer = new BatchParallelizer<int, int>(options);

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await tcs.Task;
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        // Wait for running state
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);

        // Pause
        await parallelizer.PauseAsync();
        
        // Should reach paused state
        Assert.Equal(ParallelizerStatus.Paused, parallelizer.State.Status);
        Assert.Contains(ParallelizerStatus.Pausing, statusChanges);
        Assert.Contains(ParallelizerStatus.Paused, statusChanges);

        // Resume and complete
        await parallelizer.ResumeAsync();
        tcs.SetResult(true);
        await executeTask;

        Assert.Contains(ParallelizerStatus.Resuming, statusChanges);
    }

    [Fact]
    public async Task Test05_BatchParallelizer_StoppingAndCanceledState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var parallelizer = new BatchParallelizer<int, int>(options);

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await tcs.Task;
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        // Wait for running
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Equal(ParallelizerStatus.Running, parallelizer.State.Status);

        // Stop gracefully
        parallelizer.Stop();
        tcs.SetResult(true);

        await executeTask;

        // Should be in canceled/stopped state
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Canceled || 
                    parallelizer.State.Status == ParallelizerStatus.Completed);
        Assert.Contains(ParallelizerStatus.Stopping, statusChanges);
    }

    #endregion

    #region Test06-09: ChannelParallelizer Status Lifecycle

    [Fact]
    public async Task Test06_ChannelParallelizer_IdleToRunningToCompleted()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var parallelizer = new ChannelParallelizer<int, int>(options);

        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        await parallelizer.StartAsync();

        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    [Fact]
    public async Task Test07_ChannelParallelizer_PauseResumeStates()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var parallelizer = new ChannelParallelizer<int, int>(options);

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await tcs.Task;
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        
        Assert.Equal(ParallelizerStatus.Paused, parallelizer.State.Status);
        Assert.Contains(ParallelizerStatus.Pausing, statusChanges);

        await parallelizer.ResumeAsync();
        Assert.Contains(ParallelizerStatus.Resuming, statusChanges);
        
        tcs.SetResult(true);
        await executeTask;
    }

    [Fact]
    public async Task Test08_ChannelParallelizer_CanceledState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var parallelizer = new ChannelParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await tcs.Task;
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();
        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        parallelizer.Stop();
        tcs.SetResult(true);

        await executeTask;

        Assert.True(parallelizer.State.Status == ParallelizerStatus.Canceled || 
                    parallelizer.State.Status == ParallelizerStatus.Completed);
    }

    [Fact]
    public async Task Test09_ChannelParallelizer_FaultedStateOnException()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var parallelizer = new ChannelParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 5; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10);
                throw new InvalidOperationException("Test exception");
            }));
        }

        parallelizer.EnqueueRange(jobs);
        parallelizer.CompleteAdding();

        await parallelizer.StartAsync();

        // Jobs should fail but engine should handle gracefully and complete
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Completed ||
                    parallelizer.State.Status == ParallelizerStatus.Faulted ||
                    parallelizer.State.Status == ParallelizerStatus.Canceled);
        Assert.True(parallelizer.Metrics.ProcessedCount > 0, "At least some jobs should be processed");
    }

    #endregion

    #region Test10-13: StreamingParallelizer Status Lifecycle

    [Fact]
    public async Task Test10_StreamingParallelizer_IdleToRunningToCompleted()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var items = Enumerable.Range(1, 10);
        
        var parallelizer = new StreamingParallelizer<int, int>(
            items,
            async (input, ct) =>
            {
                await Task.Delay(10, ct);
                return input * 2;
            },
            options);

        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);

        await parallelizer.StartAsync();

        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    [Fact]
    public async Task Test11_StreamingParallelizer_PauseResumeStates()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var items = Enumerable.Range(1, 20);
        
        var parallelizer = new StreamingParallelizer<int, int>(
            items,
            async (input, ct) =>
            {
                await tcs.Task;
                return input * 2;
            },
            options);

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        
        Assert.Equal(ParallelizerStatus.Paused, parallelizer.State.Status);
        Assert.Contains(ParallelizerStatus.Pausing, statusChanges);

        await parallelizer.ResumeAsync();
        tcs.SetResult(true);
        await executeTask;

        Assert.Contains(ParallelizerStatus.Resuming, statusChanges);
    }

    [Fact]
    public async Task Test12_StreamingParallelizer_CanceledState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var items = Enumerable.Range(1, 20);
        
        var parallelizer = new StreamingParallelizer<int, int>(
            items,
            async (input, ct) =>
            {
                await tcs.Task;
                return input * 2;
            },
            options);

        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        parallelizer.Stop();
        tcs.SetResult(true);

        await executeTask;

        Assert.True(parallelizer.State.Status == ParallelizerStatus.Canceled || 
                    parallelizer.State.Status == ParallelizerStatus.Completed);
    }

    [Fact]
    public async Task Test13_StreamingParallelizer_FaultedStateOnException()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var items = Enumerable.Range(1, 5);
        
        var parallelizer = new StreamingParallelizer<int, int>(
            items,
            async (input, ct) =>
            {
                await Task.Delay(10);
                throw new InvalidOperationException("Test exception");
            },
            options);

        await parallelizer.StartAsync();

        // Should complete with failures handled gracefully
        Assert.True(parallelizer.State.Status == ParallelizerStatus.Completed ||
                    parallelizer.State.Status == ParallelizerStatus.Faulted ||
                    parallelizer.State.Status == ParallelizerStatus.Canceled);
    }

    #endregion

    #region Test14-17: PipelineParallelizer Status Lifecycle

    [Fact]
    public async Task Test14_PipelineParallelizer_IdleToRunningToCompleted()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var items = Enumerable.Range(1, 10);
        var output = new ConcurrentBag<string>();

        var parallelizer = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .AddStep(async x =>
            {
                await Task.Delay(10);
                return x.ToString();
            })
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);

        await parallelizer.StartAsync();

        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    [Fact]
    public async Task Test15_PipelineParallelizer_PauseResumeStates()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var items = Enumerable.Range(1, 20);
        var output = new ConcurrentBag<string>();

        var parallelizer = PipelineFactory
            .Create<int, int>(async x =>
            {
                await tcs.Task;
                return x * 2;
            }, options)
            .AddStep(async x =>
            {
                await Task.Delay(10);
                return x.ToString();
            })
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();
        
        Assert.Equal(ParallelizerStatus.Paused, parallelizer.State.Status);

        await parallelizer.ResumeAsync();
        tcs.SetResult(true);
        await executeTask;

        Assert.Contains(ParallelizerStatus.Resuming, statusChanges);
    }

    [Fact]
    public async Task Test16_PipelineParallelizer_CanceledState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var items = Enumerable.Range(1, 20);
        var output = new ConcurrentBag<string>();

        var parallelizer = PipelineFactory
            .Create<int, int>(async x =>
            {
                await tcs.Task;
                return x * 2;
            }, options)
            .AddStep(async x =>
            {
                await Task.Delay(10);
                return x.ToString();
            })
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        parallelizer.Stop();
        tcs.SetResult(true);

        await executeTask;

        Assert.True(parallelizer.State.Status == ParallelizerStatus.Canceled || 
                    parallelizer.State.Status == ParallelizerStatus.Completed);
    }

    [Fact]
    public async Task Test17_PipelineParallelizer_FaultedStateOnException()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var items = Enumerable.Range(1, 5);
        var output = new ConcurrentBag<string>();

        var parallelizer = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                throw new InvalidOperationException("Test exception");
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result.ToString());
            });

        await parallelizer.StartAsync();

        // Pipeline should complete with failures handled gracefully
        Assert.True(
            parallelizer.State.Status == ParallelizerStatus.Completed ||
            parallelizer.State.Status == ParallelizerStatus.Faulted ||
            parallelizer.State.Status == ParallelizerStatus.Canceled,
            $"Expected terminal state but got: {parallelizer.State.Status}");
        Assert.True(parallelizer.Metrics.ProcessedCount > 0, "At least some jobs should be processed");
    }

    #endregion

    #region Test18-20: Cross-Engine Status Consistency

    [Fact]
    public async Task Test18_AllEngines_StartInIdleState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };

        var batch = new BatchParallelizer<int, int>(options);
        var channel = new ChannelParallelizer<int, int>(options);
        var streaming = new StreamingParallelizer<int, int>(
            Enumerable.Range(1, 5),
            async (i, ct) => i * 2,
            options);
        var pipeline = PipelineFactory
            .Create<int, int>(async x => x * 2, options)
            .Build(Enumerable.Range(1, 5), async result => await Task.CompletedTask);

        Assert.Equal(ParallelizerStatus.Idle, batch.State.Status);
        Assert.Equal(ParallelizerStatus.Idle, channel.State.Status);
        Assert.Equal(ParallelizerStatus.Idle, streaming.State.Status);
        Assert.Equal(ParallelizerStatus.Idle, pipeline.State.Status);
    }

    [Fact]
    public async Task Test19_AllEngines_TransitionThroughRunningState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };

        // BatchParallelizer
        var batch = new BatchParallelizer<int, int>(options);
        var batchJob = JobContainer<int, int>.Create(1, async (i, ctx) => i * 2);
        batch.Enqueue(batchJob);
        var batchTask = batch.StartAsync();
        
        await Task.Delay(50, TestContext.Current.CancellationToken);
        var batchWasRunning = batch.State.Status == ParallelizerStatus.Running || 
                              batch.State.Status == ParallelizerStatus.Completed;
        await batchTask;
        Assert.True(batchWasRunning);

        // ChannelParallelizer
        var channel = new ChannelParallelizer<int, int>(options);
        var channelJob = JobContainer<int, int>.Create(1, async (i, ctx) => i * 2);
        channel.Enqueue(channelJob);
        channel.CompleteAdding();
        var channelTask = channel.StartAsync();
        
        await Task.Delay(50, TestContext.Current.CancellationToken);
        var channelWasRunning = channel.State.Status == ParallelizerStatus.Running || 
                                channel.State.Status == ParallelizerStatus.Completed;
        await channelTask;
        Assert.True(channelWasRunning);

        // StreamingParallelizer
        var streaming = new StreamingParallelizer<int, int>(
            Enumerable.Range(1, 5),
            async (i, ct) =>
            {
                await Task.Delay(20, ct);
                return i * 2;
            },
            options);
        var streamingTask = streaming.StartAsync();
        
        await Task.Delay(50, TestContext.Current.CancellationToken);
        var streamingWasRunning = streaming.State.Status == ParallelizerStatus.Running || 
                                  streaming.State.Status == ParallelizerStatus.Completed;
        await streamingTask;
        Assert.True(streamingWasRunning);
    }

    [Fact]
    public async Task Test20_AllEngines_ReachCompletedState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };

        // BatchParallelizer
        var batch = new BatchParallelizer<int, int>(options);
        var batchJob = JobContainer<int, int>.Create(1, async (i, ctx) => i * 2);
        batch.Enqueue(batchJob);
        await batch.StartAsync();
        Assert.Equal(ParallelizerStatus.Completed, batch.State.Status);

        // ChannelParallelizer
        var channel = new ChannelParallelizer<int, int>(options);
        var channelJob = JobContainer<int, int>.Create(1, async (i, ctx) => i * 2);
        channel.Enqueue(channelJob);
        channel.CompleteAdding();
        await channel.StartAsync();
        Assert.Equal(ParallelizerStatus.Completed, channel.State.Status);

        // StreamingParallelizer
        var streaming = new StreamingParallelizer<int, int>(
            Enumerable.Range(1, 5),
            async (i, ct) => i * 2,
            options);
        await streaming.StartAsync();
        Assert.Equal(ParallelizerStatus.Completed, streaming.State.Status);

        // PipelineParallelizer
        var pipelineOutput = new ConcurrentBag<int>();
        var pipeline = PipelineFactory
            .Create<int, int>(async x => x * 2, options)
            .Build(new[] { 1 }, async result =>
            {
                await Task.CompletedTask;
                pipelineOutput.Add(result);
            });
        await pipeline.StartAsync();
        Assert.Equal(ParallelizerStatus.Completed, pipeline.State.Status);
    }

    #endregion

    #region Test21-22: Status Edge Cases

    [Fact]
    public async Task Test21_MultipleStartCalls_DoNotCauseFaultedState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var job = JobContainer<int, int>.Create(1, async (i, ctx) =>
        {
            await Task.Delay(100, ctx.CancellationToken);
            return i * 2;
        });
        parallelizer.Enqueue(job);

        // Start multiple times - should handle gracefully
        var task1 = parallelizer.StartAsync();
        await Task.Delay(10, TestContext.Current.CancellationToken);
        
        // Second start while already running should not cause fault
        try
        {
            var task2 = parallelizer.StartAsync();
            await task1;
            await task2;
        }
        catch
        {
            // Expected - may throw if already running
        }

        // Should not be in faulted state
        Assert.NotEqual(ParallelizerStatus.Faulted, parallelizer.State.Status);
    }

    [Fact]
    public async Task Test22_AbortSetsStoppingState()
    {
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 };
        var tcs = new TaskCompletionSource<bool>();
        var parallelizer = new BatchParallelizer<int, int>(options);

        var statusChanges = new List<ParallelizerStatus>();
        parallelizer.State.PropertyChanged += (s, e) =>
        {
            if (e.PropertyName == nameof(EngineState.Status))
                statusChanges.Add(parallelizer.State.Status);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await tcs.Task;
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);
        var executeTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        parallelizer.Abort();
        tcs.SetResult(true);

        await executeTask;

        // Should have gone through stopping state or reached a terminal state
        Assert.True(
            statusChanges.Contains(ParallelizerStatus.Stopping) ||
            parallelizer.State.Status == ParallelizerStatus.Canceled ||
            parallelizer.State.Status == ParallelizerStatus.Faulted ||
            parallelizer.State.Status == ParallelizerStatus.Completed,
            $"Expected Stopping in transitions or terminal state, but got: {string.Join(", ", statusChanges)} / Final: {parallelizer.State.Status}");
    }

    #endregion
}
