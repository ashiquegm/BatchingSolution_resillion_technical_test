using Xunit;
using Batching.Core;
using System.Diagnostics;

namespace Batching.Tests;

public class BatchingDataProcessorTests
{
    [Fact]
    public async Task ParallelWorkers_ReturnResults_WithinTwoSeconds()
    {
        using var processor = new BatchingDataProcessor();

        var stopwatch = Stopwatch.StartNew();

        var tasks = Enumerable.Range(1, 4).Select(i => Task.Run(() => processor.Process(new DataObject { Value = i }))).ToArray();

        await Task.WhenAll(tasks);

        stopwatch.Stop();

        Assert.True(stopwatch.Elapsed.TotalSeconds < 2, $"Execution took {stopwatch.Elapsed.TotalSeconds} seconds");

        for (int i = 0; i < tasks.Length; i++)
        {
            Assert.Equal((i + 1) * 2, tasks[i].Result.ProcessedValue);
        }
    }
}
