using System.Collections.Concurrent;

namespace Batching.Core;

public class BatchingDataProcessor : IDisposable
{
    private readonly BlockingCollection<Request> _queue = new BlockingCollection<Request>();

    private readonly CancellationTokenSource _cts = new();
    private readonly SemaphoreSlim _gpuLock = new(1, 1);

    private const int MaxBatchSize = 4;
    private static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(1.5);

    public BatchingDataProcessor()
    {
        Task.Run(ProcessLoop);
    }

    // Called by worker threads
    public Result Process(DataObject data)
    {
        var tcs = new TaskCompletionSource<Result>(TaskCreationOptions.RunContinuationsAsynchronously);

        _queue.Add(new Request(data, tcs));

        if (!tcs.Task.Wait(TimeSpan.FromSeconds(2)))
            throw new TimeoutException("Processing surpassed 2 seconds");

        return tcs.Task.Result;
    }

    private async Task ProcessLoop()
    {
        try
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                var batch = new List<Request>();

                var first = _queue.Take(_cts.Token);
                batch.Add(first);

                var start = DateTime.UtcNow;

                while (batch.Count < MaxBatchSize && DateTime.UtcNow - start < MaxWait && _queue.TryTake(out var next, 50))
                {
                    batch.Add(next);
                }

                await _gpuLock.WaitAsync(_cts.Token);
                try
                {
                    var results = DataProcessor.Instance.ProcessData(batch.Select(b => b.Data).ToArray());

                    for (int i = 0; i < batch.Count; i++)
                        batch[i].Completion.SetResult(results[i]);
                }
                finally
                {
                    _gpuLock.Release();
                }
            }
        }
        catch (OperationCanceledException) { }
    }

    public void Dispose()
    {
        _cts.Cancel();
        _queue.Dispose();
    }

    private record Request(DataObject Data, TaskCompletionSource<Result> Completion);
}
