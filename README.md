# SilverBullet.Parallelization

Run jobs in parallel in a .NET application. Set a worker limit, choose how work enters the engine, and handle each result or failure as it arrives. You can retry transient failures, limit the rate of new attempts, or split an operation into typed pipeline stages.

**Targets:** .NET 11 (`net11.0`) and .NET Standard 2.1 (`netstandard2.1`) · [MIT license](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/LICENSE) · [Changelog](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/CHANGELOG.md)

## Installation

From your application directory, install the package from a NuGet feed that carries it:

```sh
dotnet add package SilverBullet.Parallelization
```

To try the library **from source** instead, use the .NET 11 SDK. From the directory containing the `SilverBullet.Parallelization` checkout, create a console app alongside it:

```sh
dotnet new console -n ParallelDemo
cd ParallelDemo
dotnet add reference ../SilverBullet.Parallelization/src/SilverBullet.Parallelization.csproj
```

## First batch

Suppose you're importing quantities from a file. You want to keep the valid rows even if one row cannot be parsed. Replace `Program.cs` in your console app with this example and run `dotnet run -c Release`:

```csharp
using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading.Tasks;
using SilverBullet.Parallelization;

using var batch = ParallelizerFactory.CreateBatch<string, int>(
    new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

var quantities = new ConcurrentBag<int>();
batch.JobSucceeded += (_, result) => quantities.Add(result.Output);
batch.JobFailed += (_, error) =>
    Console.WriteLine($"Rejected '{error.Input}': {error.Exception.GetType().Name}");

foreach (var row in new[] { "12", "bad", "7" })
{
    batch.Enqueue(JobContainer<string, int>.Create(row,
        (text, _) => new ValueTask<int>(int.Parse(text))));
}

await batch.StartAsync();
Console.WriteLine($"{batch.State.Status}: {quantities.Count} rows, {quantities.Sum()} units");
```

```text
Rejected 'bad': FormatException
Completed: 2 rows, 19 units
```

`StartAsync()` waits for the run, not just the first job. `Completed` describes the engine, not the success of every row. Subscribe before starting and use a thread-safe collection because handlers can run concurrently and results can arrive out of order.

## Choose an engine

| If your application… | Use | Example |
| --- | --- | --- |
| Knows all jobs before the run | **Batch** | [Retry a failed job](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#batch) |
| Pushes jobs while workers are running | **Channel** | [Bound the queue and finish writing](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#channel) |
| Reads a sequence or async stream with one shared operation | **Streaming** | [Consume an async source](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#streaming) |
| Needs urgent work selected ahead of other pending jobs | **Priority** | [Change a queued job's priority](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#priority) |
| Passes each item through several transformations | **Pipeline** | [Build and monitor a pipeline](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#pipeline) |

For a single synchronous background operation with progress reporting, see [ThreadManagedWorker](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/ENGINES_GUIDE.md#threadmanagedworker).

## Reference

- [Guides and troubleshooting](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/README.md) — choose a workflow and combine execution policies.
- [Metrics](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Monitoring/METRICS.md) — count outcomes, classify results and observe changes.
- [Application examples](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Integration/APPLICATIONS.md) — WPF progress, ASP.NET Core request cancellation and other UI frameworks.

- [API reference](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Engines/API_REFERENCE.md) — lifecycle, timeouts, retries, rate limits, events and metrics.
- [Performance tuning](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Performance/TUNING.md) — choose worker and queue limits, then [measure the effect](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Performance/MEASUREMENT.md).
- [Object pools](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/docs/Performance/OBJECTPOOL.md) — rent temporary buffers, reset reusable objects and manage token lifetimes.

## Community & Support

Follow SilverBullet.Parallelization releases, ask questions, and share how you use the library in your .NET projects.

[![Telegram](https://img.shields.io/badge/Telegram-Join%20Channel-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://t.me/SilverBullet_Soft)
[![GitHub Discussions](https://img.shields.io/badge/GitHub-Discussions-8250DF?style=for-the-badge&logo=github&logoColor=white)](https://github.com/mohamm4dx/SilverBullet.Parallelization/discussions)
[![GitHub Issues](https://img.shields.io/badge/GitHub-Issues-238636?style=for-the-badge&logo=github&logoColor=white)](https://github.com/mohamm4dx/SilverBullet.Parallelization/issues)

- **[Releases](https://github.com/mohamm4dx/SilverBullet.Parallelization/releases)** — Read release notes and see what changed in each version.
- **[Discussions](https://github.com/mohamm4dx/SilverBullet.Parallelization/discussions)** — Ask which engine fits your workload, share examples, or discuss ideas.
- **[Issues](https://github.com/mohamm4dx/SilverBullet.Parallelization/issues)** — Request a feature or report a bug. For bugs, include the package version, .NET version, and a minimal example that reproduces the problem.

## License

[MIT](https://github.com/mohamm4dx/SilverBullet.Parallelization/blob/main/LICENSE) · Copyright (c) 2026 SilverBullet Team
