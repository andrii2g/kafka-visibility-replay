using System.Globalization;
using System.Text.Json;

namespace KafkaVisibilityReplay;

internal static class ReplayCommand
{
    private const string Usage = "Usage: dotnet run -- <event-log.jsonl> [--from-offset <non-negative integer>]";

    public static int Run(string[] args, TextWriter output, TextWriter error)
    {
        if (args is ["--help"] or ["-h"])
        {
            output.WriteLine(Usage);
            return 0;
        }

        long fromOffset = 0;
        if (args.Length is not (1 or 3) || string.IsNullOrWhiteSpace(args[0]) ||
            args[0].StartsWith('-') ||
            (args.Length == 3 && (args[1] != "--from-offset" ||
                !long.TryParse(args[2], NumberStyles.None, CultureInfo.InvariantCulture, out fromOffset))))
        {
            error.WriteLine(Usage);
            return 2;
        }

        var path = args[0];
        try
        {
            return Replay(path, fromOffset, output, error);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            error.WriteLine($"ERROR: Could not replay '{path}': {exception.Message}");
            return 1;
        }
    }

    private static int Replay(string path, long fromOffset, TextWriter output, TextWriter error)
    {
        var partition = new PartitionLog();
        var committedOffset = fromOffset;
        var uncommittedOffset = fromOffset;
        var lineNumber = 0;

        output.WriteLine(FormattableString.Invariant($"Replaying from offset {fromOffset}"));
        foreach (var line in File.ReadLines(path))
        {
            lineNumber++;
            if (string.IsNullOrWhiteSpace(line))
            {
                continue;
            }

            PartitionEvent entry;
            long offset;
            try
            {
                entry = EventLogReader.ParseLine(line);
                offset = partition.Apply(entry);
            }
            catch (Exception exception) when (exception is JsonException or FormatException or InvalidOperationException)
            {
                error.WriteLine(FormattableString.Invariant($"ERROR: {path}:{lineNumber}: {exception.Message}"));
                return 1;
            }

            output.WriteLine(FormattableString.Invariant(
                $"offset={offset} {Describe(entry)}  high_watermark={partition.HighWatermark}  lso={partition.LastStableOffset} (exclusive)"));

            var committed = partition.Poll(IsolationLevel.ReadCommitted, committedOffset);
            var uncommitted = partition.Poll(IsolationLevel.ReadUncommitted, uncommittedOffset);
            PrintPoll(output, "read_committed", committed);
            PrintPoll(output, "read_uncommitted", uncommitted);
            committedOffset = committed.NextOffset;
            uncommittedOffset = uncommitted.NextOffset;
        }

        return 0;
    }

    private static string Describe(PartitionEvent entry) => entry switch
    {
        PartitionEvent.Append { TransactionId: null } append => $"append value={JsonSerializer.Serialize(append.Value)}",
        PartitionEvent.Append append =>
            $"append value={JsonSerializer.Serialize(append.Value)} transaction={JsonSerializer.Serialize(append.TransactionId)}",
        PartitionEvent.Resolve marker =>
            $"{marker.Outcome.ToString().ToLowerInvariant()} transaction={JsonSerializer.Serialize(marker.TransactionId)}",
        _ => throw new ArgumentOutOfRangeException(nameof(entry))
    };

    private static void PrintPoll(TextWriter output, string isolation, PollResult result)
    {
        var records = string.Join(", ", result.Records.Select(record => FormattableString.Invariant(
            $"{record.Offset}:{JsonSerializer.Serialize(record.Value)}")));
        output.WriteLine(FormattableString.Invariant($"  {isolation,-16}  new=[{records}]  next={result.NextOffset}"));
    }
}
