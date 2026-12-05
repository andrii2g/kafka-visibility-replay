namespace KafkaVisibilityReplay;

internal abstract record PartitionEvent
{
    internal sealed record Append(string Value, string? TransactionId = null) : PartitionEvent;

    internal sealed record Resolve(string TransactionId, TransactionOutcome Outcome) : PartitionEvent;
}

internal enum TransactionOutcome
{
    Commit,
    Abort
}
