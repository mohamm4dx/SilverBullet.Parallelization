# Using the engines in applications

[Documentation](../README.md) · [Metrics](../Monitoring/METRICS.md) · [Stop vs. abort](../Engines/API_REFERENCE.md#lifecycle)

Use a fresh engine for each independent run. Subscribe before starting, await the run task and dispose the engine afterwards. A completed run can contain individual errors. Handle `JobFailed` separately from exceptions thrown by `StartAsync()`.

## WPF

Create a WPF project and [add the library](../../README.md#installation). Put these controls inside the window's layout container:

```xml
<StackPanel Margin="16">
    <Button x:Name="RunButton" Click="Run_Click" Content="Run" />
    <Button x:Name="CancelButton" Click="Cancel_Click" Content="Cancel" IsEnabled="False" />
    <ProgressBar x:Name="Bar" Minimum="0" Maximum="100" Height="16" />
    <TextBlock x:Name="StatusText" />
</StackPanel>
```

Import `System`, `System.Threading`, `System.Threading.Tasks`, `System.Windows`, `System.Windows.Threading` and `SilverBullet.Parallelization`. Add these members inside `MainWindow`. The delay stands in for cancellable I/O.

```csharp
private Action? cancelRun;
private void Cancel_Click(object sender, RoutedEventArgs e) => cancelRun?.Invoke();

private async void Run_Click(object sender, RoutedEventArgs e)
{
    using var batch = ParallelizerFactory.CreateBatch<int, int>(
        new BatchParallelizerOptions { MaxDegreeOfParallelism = 4 });
    int failed = 0;
    batch.JobFailed += (_, _) => Interlocked.Increment(ref failed);
    for (int i = 0; i < 100; i++)
        batch.Enqueue(JobContainer<int, int>.Create(i, async (n, ctx) =>
        {
            await Task.Delay(100, ctx.CancellationToken).ConfigureAwait(false);
            return n * n;
        }));

    RunButton.IsEnabled = false;
    CancelButton.IsEnabled = true;
    cancelRun = () => batch.Abort();
    var timer = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(150) };
    void Refresh()
    {
        Bar.Value = batch.Metrics.Progress * 100;
        StatusText.Text = $"{batch.State.Status}: {batch.Metrics.ProcessedCount}/100, errors: {Volatile.Read(ref failed)}";
    }
    timer.Tick += (_, _) => Refresh();
    try
    {
        Refresh();
        timer.Start();
        await batch.StartAsync();
        Refresh();
    }
    catch (Exception ex) { StatusText.Text = ex.Message; }
    finally
    {
        timer.Stop();
        cancelRun = null;
        CancelButton.IsEnabled = false;
        RunButton.IsEnabled = true;
    }
}
```

The timer runs on the UI thread. Workers only change a counter. This avoids posting a dispatcher operation for every row. Invoke `cancelRun?.Invoke()` when closing the window if the work belongs to that window. Abort is cooperative; keep awaiting the run. Don't block the dispatcher with `.Wait()` or `.Result`.

## ASP.NET Core

For small, bounded requests, try this `Program.cs` in a `dotnet new web` project with the library referenced. POST `[3,1,3]` as JSON to `/squares`. The response should contain `values: [9,1,9]`. Input indices, not completion order, determine the positions.

```csharp
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using SilverBullet.Parallelization;
using System.Threading;
using System.Threading.Tasks;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();
app.MapPost("/squares", async Task<IResult> (int[] numbers, CancellationToken aborted) =>
{
    if (numbers.Length is 0 or > 100)
        return Results.BadRequest("Send 1 to 100 integers.");

    using var batch = ParallelizerFactory.CreateBatch<int, long>(
        new BatchParallelizerOptions { MaxDegreeOfParallelism = 4 });
    var values = new long[numbers.Length];
    int failures = 0;
    batch.JobSucceeded += (_, r) => values[r.Input] = r.Output;
    batch.JobFailed += (_, _) => Interlocked.Increment(ref failures);
    for (int i = 0; i < numbers.Length; i++)
        batch.Enqueue(JobContainer<int, long>.Create(i, async (index, ctx) =>
        {
            await Task.Delay(10, ctx.CancellationToken); // simulate asynchronous I/O
            return (long)numbers[index] * numbers[index];
        }));

    aborted.ThrowIfCancellationRequested();
    var run = batch.StartAsync();
    using var registration = aborted.Register(() => batch.Abort());
    await run;
    aborted.ThrowIfCancellationRequested();
    if (failures != 0 || batch.State.Status != ParallelizerStatus.Completed)
        return Results.Problem("The batch did not finish successfully.");
    return Results.Ok(new { values, processed = batch.Metrics.ProcessedCount });
});
app.Run();
```

The request token is bound to `RequestAborted`. Registration connects it to the engine; jobs still need to pass their token to real I/O. This example uses individual events, not buffered delivery. Squaring alone is too cheap to justify parallel scheduling.

- Four workers **per request** is not a server-wide limit. Bound admission separately if requests share a limited downstream service. Don't use a single EF Core `DbContext` concurrently or access `HttpContext` from workers.
- For jobs that outlive a request, enqueue a job description, return `202 Accepted` with a job ID and process it in a hosted worker. Store status by ID and authorize reads. Use durable storage if jobs must survive restarts. Don't capture request-scoped services in background work.
- For live browser progress, send periodic snapshots through SignalR or poll a status endpoint. Keep counts for each run separate.

## Other UI frameworks

- **WinForms:** use a `System.Windows.Forms.Timer` to refresh the progress bar on the UI thread. For individual notifications use `BeginInvoke` while the form is alive.
- **Blazor:** update component state through `InvokeAsync` and call `StateHasChanged`. Cancel sampling and detach handlers when the component is disposed. For server jobs, send data to the client, not the engine instance.
- **.NET MAUI:** use `MainThread.BeginInvokeOnMainThread` for UI changes from callbacks. Stop updates when the page is no longer active.

For an unknown total, show a spinner and counts rather than a fabricated percentage. See [metrics by engine](../Monitoring/METRICS.md#build-a-progress-display).
