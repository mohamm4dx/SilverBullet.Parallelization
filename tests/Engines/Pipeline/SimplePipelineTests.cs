using System;
using System.Linq;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using Xunit;
using SilverBullet.Parallelization;

namespace SilverBullet.Parallelization.Tests.Engines.Pipeline;

public class SimplePipelineTests
{
    [Fact]
    public async Task DebugPipelineExecution()
    {
        var input = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<int>();

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            })
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        Console.WriteLine($"Output count: {output.Count}");
        Console.WriteLine($"Metrics.ProcessedCount: {pipeline.Metrics.ProcessedCount}");
        var successCount = pipeline.Metrics.Custom["Result.Successful"].Value;
        Console.WriteLine($"Metrics.Custom[Result.Successful].Value: {successCount}");
        
        Assert.Equal(3, output.Count);
    }
}
