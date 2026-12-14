using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Core;

/// <summary>
/// Progressive test suite for Phase 1: Core Components.
/// Tests are written incrementally and verified one-by-one.
/// </summary>
public class ProgressiveTests
{
    #region Phase 1: Core Components (10 tests)

    [Fact]
    public void Test01_BasicCreation()
    {
        // Arrange & Act
        var parallelizer = new BatchParallelizer<int, int>();

        // Assert
        Assert.NotNull(parallelizer);
        Assert.Equal(ParallelizerStatus.Idle, parallelizer.State.Status);
    }

    [Fact]
    public void Test02_WithOptions()
    {
        // Arrange
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 5 };

        // Act
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Assert
        Assert.Equal(5, parallelizer.State.MaxDegreeOfParallelism);
    }

    [Fact]
    public void Test03_EnqueueJobs()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();
        var jobs = new[] { 1, 2, 3, 4, 5 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();

        // Act
        parallelizer.EnqueueRange(jobs);

        // Assert
        Assert.Equal(5, parallelizer.PendingJobsCount);
    }

    [Fact]
    public async Task Test04_ExecuteSimpleJobs()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();
        var results = new System.Collections.Concurrent.ConcurrentBag<int>();
        parallelizer.JobSucceeded += (s, result) => { results.Add(result.Output); };

        var jobs = new[] { 1, 2, 3 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();
        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(3, results.Count);
        Assert.Contains(2, results);
        Assert.Contains(4, results);
        Assert.Contains(6, results);
    }

    [Fact]
    public async Task Test05_StateTransition()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();
        var jobs = new[] { 1, 2, 3 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();
        parallelizer.EnqueueRange(jobs);

        // Act
        var initialState = parallelizer.State.Status;
        await parallelizer.StartAsync();
        var finalState = parallelizer.State.Status;

        // Assert
        Assert.Equal(ParallelizerStatus.Idle, initialState);
        Assert.Equal(ParallelizerStatus.Completed, finalState);
    }

    [Fact]
    public async Task Test06_MetricsTracking()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();
        var jobs = new[] { 1, 2, 3, 4, 5 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();
        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert
        var metrics = parallelizer.Metrics;
        Assert.Equal(5, metrics.ProcessedCount);    }

    [Fact]
    public async Task Test07_Events()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();
        var eventFired = false;
        parallelizer.ExecutionCompleted += (s, e) => { eventFired = true; };

        var jobs = new[] { 1, 2, 3 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();
        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.True(eventFired);
    }

    [Fact]
    public async Task Test08_EmptyJobList()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>();

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    [Fact]
    public async Task Test09_DOPChange()
    {
        // Arrange
        var options = new ChannelParallelizerOptions { MaxDegreeOfParallelism = 10 }; // Start with higher DOP
        var parallelizer = new BatchParallelizer<int, int>(options);

        // Act
        await parallelizer.ChangeDegreeOfParallelismAsync(5);

        // Assert
        Assert.Equal(10, parallelizer.State.MaxDegreeOfParallelism); // Max stays the same
        Assert.Equal(5, parallelizer.State.DegreeOfParallelism); // Current DOP changed to 5
    }

    [Fact]
    public async Task Test10_MultipleExecutions()
    {
        // Arrange - First execution
        var parallelizer1 = new BatchParallelizer<int, int>();
        var results1 = new System.Collections.Concurrent.ConcurrentBag<int>();
        parallelizer1.JobSucceeded += (s, result) => { results1.Add(result.Output); };

        var jobs1 = new[] { 1, 2, 3 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 2)))
            .ToList();
        parallelizer1.EnqueueRange(jobs1);

        // Act - First execution
        await parallelizer1.StartAsync();

        // Arrange - Second execution (new instance)
        var parallelizer2 = new BatchParallelizer<int, int>();
        var results2 = new System.Collections.Concurrent.ConcurrentBag<int>();
        parallelizer2.JobSucceeded += (s, result) => { results2.Add(result.Output); };

        var jobs2 = new[] { 4, 5, 6 }
            .Select(x => JobContainer<int, int>.Create(x, (input, ctx) => ValueTask.FromResult(input * 3)))
            .ToList();
        parallelizer2.EnqueueRange(jobs2);

        // Act - Second execution
        await parallelizer2.StartAsync();

        // Assert
        Assert.Equal(3, results1.Count);
        Assert.Equal(3, results2.Count);
        Assert.Contains(12, results2);
        Assert.Contains(15, results2);
        Assert.Contains(18, results2);
    }

    #endregion
}
