namespace Batching.Core;

public sealed class DataProcessor
{
    private static readonly Lazy<DataProcessor> _instance = new(() => new DataProcessor());

    public static DataProcessor Instance => _instance.Value;

    private DataProcessor() { }

    // NOT re-entrant
    public Result[] ProcessData(DataObject[] data)
    {
        // Simulate GPU taking 1 second
        Thread.Sleep(1000);

        return data.Select(d => new Result
        {
            ProcessedValue = d.Value * 2
        }).ToArray();
    }
}
