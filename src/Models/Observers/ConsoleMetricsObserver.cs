using System.Text;

namespace SilverBullet.Parallelization;

/// <summary>
/// Console-based metrics observer that displays real-time updates to the terminal.
/// Provides formatted output with color-coded progress indicators and performance metrics.
/// </summary>
/// <remarks>
/// This observer is optimized for console applications and supports both single-line updates
/// (using cursor positioning) and multi-line snapshots for detailed monitoring.
/// </remarks>
public sealed class ConsoleMetricsObserver : IMetricsObserver
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ConsoleMetricsObserver"/> class.
    /// </summary>
    /// <param name="useSingleLine">
    /// If true, updates overwrite the previous line for a compact display.
    /// If false, each update creates a new line.
    /// </param>
    /// <param name="useColors">
    /// If true, uses ANSI color codes for enhanced readability.
    /// If false, uses plain text only.
    /// </param>
    public ConsoleMetricsObserver(bool useSingleLine = true, bool useColors = true)
    {
        _useSingleLine = useSingleLine;
        _useColors = useColors;
    }
    #endregion

    #region Fields
    private readonly bool _useSingleLine;
    private readonly bool _useColors;
    private int _lastLineCount;
    private readonly object _consoleLock = new();
    #endregion

    #region Methods
    /// <summary>
    /// Called when any metric property changes.
    /// For console output, this method is typically not used (snapshot mode is preferred).
    /// </summary>
    public void OnMetricChanged(IObservableMetrics metrics, string propertyName)
    {
        // For console, we typically don't react to individual property changes
        // as it would create too much output. Snapshots are more efficient.
    }

    /// <summary>
    /// Displays a formatted snapshot of all metrics to the console.
    /// </summary>
    public void OnMetricsSnapshot(IObservableMetrics metrics)
    {
        lock (_consoleLock)
        {
            var output = FormatMetrics(metrics);

            if (_useSingleLine)
            {
                // Clear previous lines and rewrite
                ClearPreviousLines();
                Console.Write(output);
            }
            else
            {
                Console.WriteLine(output);
            }
        }
    }

    private string FormatMetrics(IObservableMetrics metrics)
    {
        var sb = new StringBuilder();

        // Progress bar
        var progressBar = CreateProgressBar(metrics.Progress);
        sb.AppendLine(progressBar);

        // Core metrics
        sb.Append($"Processed: {FormatNumber(metrics.ProcessedCount)}/{FormatNumber(metrics.TotalCount)}");

        // Check for result metrics in custom registry (if ExecutionMetrics)
        if (metrics is ExecutionMetrics execMetrics)
        {
            var customMetrics = execMetrics.Custom;
            var successCount = customMetrics["Result.Successful"].Value;
            var failedCount = customMetrics["Result.Failed"].Value;

            if (successCount > 0 || failedCount > 0)
            {
                var total = successCount + failedCount;
                var successRate = total > 0 ? successCount / total : 0.0;

                sb.Append($" | Success: {FormatSuccess((int)successCount, successRate)}");
                sb.Append($" | Failed: {FormatError((int)failedCount)}");
            }
        }
        sb.AppendLine();

        // Performance metrics
        sb.Append($"CPM: {FormatNumber(metrics.CPM)}");
        sb.Append($" | Elapsed: {FormatTimeSpan(metrics.Elapsed)}");

        // ETA is DateTime, need to convert to TimeSpan
        var etaTimeSpan = metrics.ETA > DateTime.Now ? metrics.ETA - DateTime.Now : TimeSpan.Zero;
        sb.Append($" | ETA: {FormatTimeSpan(etaTimeSpan)}");
        sb.AppendLine();

        // Resource metrics (if available)
        if (metrics.CpuUsage > 0 || metrics.MemoryUsage > 0)
        {
            sb.Append($"CPU: {metrics.CpuUsage:F1}%");
            sb.Append($" | Memory: {FormatBytes(metrics.MemoryUsage)}");
            sb.AppendLine();
        }

        // Additional counts (if non-zero)
        var additionalInfo = new List<string>();

        // Check for domain-specific result categories
        if (metrics is ExecutionMetrics execMetrics2)
        {
            var customMetrics = execMetrics2.Custom;
            var toCheckCount = customMetrics["Result.ToCheck"].Value;
            var customCount = customMetrics["Result.Custom"].Value;

            if (toCheckCount > 0)
                additionalInfo.Add($"ToCheck: {(int)toCheckCount}");
            if (customCount > 0)
                additionalInfo.Add($"Custom: {(int)customCount}");
        }

        // Universal metrics
        if (metrics.RetriedCount > 0)
            additionalInfo.Add($"Retried: {metrics.RetriedCount}");
        if (metrics.SkippedCount > 0)
            additionalInfo.Add($"Skipped: {metrics.SkippedCount}");

        if (additionalInfo.Count > 0)
        {
            sb.AppendLine(string.Join(" | ", additionalInfo));
        }

        // Proxy status (if available in custom metrics)
        if (metrics is ExecutionMetrics execMetrics3)
        {
            var customMetrics = execMetrics3.Custom;
            var totalProxies = customMetrics["Proxy.Total"].Value;

            if (totalProxies > 0)
            {
                var aliveProxies = customMetrics["Proxy.Alive"].Value;
                var bannedProxies = customMetrics["Proxy.Banned"].Value;
                var badProxies = customMetrics["Proxy.Bad"].Value;

                sb.AppendLine($"Proxies: {(int)aliveProxies}/{(int)totalProxies} alive | {(int)bannedProxies} banned | {(int)badProxies} bad");
            }
        }

        _lastLineCount = sb.ToString().Split('\n').Length;
        return sb.ToString();
    }

    private string CreateProgressBar(double progress)
    {
        const int barWidth = 50;
        var filledWidth = (int)(progress * barWidth);
        var emptyWidth = barWidth - filledWidth;

        var bar = new string('█', filledWidth) + new string('░', emptyWidth);
        var percentage = $"{progress * 100:F1}%".PadLeft(6);

        if (_useColors)
        {
            var color = progress switch
            {
                >= 0.75 => "\x1b[32m", // Green
                >= 0.50 => "\x1b[33m", // Yellow
                >= 0.25 => "\x1b[36m", // Cyan
                _ => "\x1b[31m"         // Red
            };
            return $"{color}[{bar}] {percentage}\x1b[0m";
        }

        return $"[{bar}] {percentage}";
    }

    private string FormatSuccess(int count, double rate)
    {
        var rateStr = $"{rate * 100:F1}%";
        if (_useColors)
        {
            var color = rate switch
            {
                >= 0.95 => "\x1b[32m", // Green
                >= 0.80 => "\x1b[33m", // Yellow
                _ => "\x1b[31m"         // Red
            };
            return $"{color}{count} ({rateStr})\x1b[0m";
        }
        return $"{count} ({rateStr})";
    }

    private string FormatError(int count)
    {
        if (_useColors && count > 0)
        {
            return $"\x1b[31m{count}\x1b[0m";
        }
        return count.ToString();
    }

    private string FormatNumber(long number)
    {
        return number switch
        {
            >= 1_000_000 => $"{number / 1_000_000.0:F1}M",
            >= 1_000 => $"{number / 1_000.0:F1}K",
            _ => number.ToString()
        };
    }

    private string FormatTimeSpan(TimeSpan ts)
    {
        if (ts.TotalHours >= 1)
            return $"{(int)ts.TotalHours}h {ts.Minutes}m";
        if (ts.TotalMinutes >= 1)
            return $"{(int)ts.TotalMinutes}m {ts.Seconds}s";
        return $"{ts.Seconds}s";
    }

    private string FormatBytes(double bytes)
    {
        return bytes switch
        {
            >= 1_073_741_824 => $"{bytes / 1_073_741_824:F1} GB",
            >= 1_048_576 => $"{bytes / 1_048_576:F1} MB",
            >= 1_024 => $"{bytes / 1_024:F1} KB",
            _ => $"{bytes:F0} B"
        };
    }

    private void ClearPreviousLines()
    {
        if (_lastLineCount > 0)
        {
            Console.SetCursorPosition(0, Console.CursorTop - _lastLineCount);
            for (int i = 0; i < _lastLineCount; i++)
            {
                Console.Write(new string(' ', Console.WindowWidth));
            }
            Console.SetCursorPosition(0, Console.CursorTop - _lastLineCount);
        }
    }
    #endregion
}