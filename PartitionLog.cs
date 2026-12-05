namespace KafkaVisibilityReplay;

internal enum IsolationLevel
{
    ReadCommitted,
    ReadUncommitted
}

internal sealed record VisibleRecord(long Offset, string Value);

internal sealed record PollResult(IReadOnlyList<VisibleRecord> Records, long NextOffset);

internal sealed class PartitionLog
{
    private readonly List<LogEntry> entries = [];
    private readonly Dictionary<string, Transaction> openTransactions = new(StringComparer.Ordinal);

    // Each append in this offline model is immediately replicated.
    public long HighWatermark => entries.Count;

    public long LastStableOffset => openTransactions.Count == 0
        ? HighWatermark
        : openTransactions.Values.Min(transaction => transaction.FirstOffset);

    public long Apply(PartitionEvent partitionEvent)
    {
        long offset = HighWatermark;
        switch (partitionEvent)
        {
            case PartitionEvent.Append append:
                Append(append, offset);
                break;
            case PartitionEvent.Resolve resolve:
                Resolve(resolve);
                break;
            default:
                throw new ArgumentException("Unknown partition event.", nameof(partitionEvent));
        }

        return offset;
    }

    public PollResult Poll(IsolationLevel isolation, long fromOffset)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromOffset);

        long endOffset = isolation switch
        {
            IsolationLevel.ReadCommitted => LastStableOffset,
            IsolationLevel.ReadUncommitted => HighWatermark,
            _ => throw new ArgumentOutOfRangeException(nameof(isolation))
        };

        // A cursor ahead of the readable range waits at its current position.
        if (fromOffset >= endOffset)
        {
            return new PollResult([], fromOffset);
        }

        List<VisibleRecord> records = [];
        for (long offset = fromOffset; offset < endOffset; offset++)
        {
            LogEntry entry = entries[(int)offset];
            if (entry.Value is not { } value)
            {
                continue; // Transaction markers occupy an offset without delivering a record.
            }

            if (isolation == IsolationLevel.ReadCommitted && entry.Transaction?.IsAborted == true)
            {
                continue;
            }

            records.Add(new VisibleRecord(offset, value));
        }

        return new PollResult(records, endOffset);
    }

    private void Append(PartitionEvent.Append append, long offset)
    {
        ArgumentNullException.ThrowIfNull(append.Value);

        Transaction? transaction = null;
        if (append.TransactionId is { } id && !openTransactions.TryGetValue(id, out transaction))
        {
            transaction = new Transaction(offset);
            openTransactions.Add(id, transaction);
        }

        entries.Add(new LogEntry(append.Value, transaction));
    }

    private void Resolve(PartitionEvent.Resolve resolve)
    {
        if (!openTransactions.TryGetValue(resolve.TransactionId, out Transaction? transaction))
        {
            throw new InvalidOperationException($"Transaction '{resolve.TransactionId}' is not open.");
        }

        transaction.IsAborted = resolve.Outcome switch
        {
            TransactionOutcome.Commit => false,
            TransactionOutcome.Abort => true,
            _ => throw new ArgumentOutOfRangeException(nameof(resolve))
        };

        entries.Add(new LogEntry(null, null));
        openTransactions.Remove(resolve.TransactionId);
    }

    private sealed record LogEntry(string? Value, Transaction? Transaction);

    private sealed class Transaction(long firstOffset)
    {
        public long FirstOffset { get; } = firstOffset;

        public bool IsAborted { get; set; }
    }
}
