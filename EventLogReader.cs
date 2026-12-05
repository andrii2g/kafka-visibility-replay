using System.Text.Json;

namespace KafkaVisibilityReplay;

internal static class EventLogReader
{
    public static PartitionEvent ParseLine(string line)
    {
        using var document = JsonDocument.Parse(line);
        var entry = document.RootElement;
        if (entry.ValueKind != JsonValueKind.Object)
        {
            throw new FormatException("Expected a JSON object.");
        }

        var type = ReadRequiredString(entry, "type");
        return type switch
        {
            "append" => new PartitionEvent.Append(
                ReadRequiredString(entry, "value"),
                entry.TryGetProperty("transaction", out _) ? ReadTransactionId(entry) : null),
            "commit" => ReadMarker(entry, TransactionOutcome.Commit),
            "abort" => ReadMarker(entry, TransactionOutcome.Abort),
            _ => throw new FormatException("Event type must be append, commit, or abort.")
        };
    }

    private static PartitionEvent.Resolve ReadMarker(JsonElement entry, TransactionOutcome outcome)
    {
        if (entry.TryGetProperty("value", out _))
        {
            throw new FormatException("A transaction marker cannot have a 'value' field.");
        }

        return new PartitionEvent.Resolve(ReadTransactionId(entry), outcome);
    }

    private static string ReadTransactionId(JsonElement entry)
    {
        var transactionId = ReadRequiredString(entry, "transaction");
        if (string.IsNullOrWhiteSpace(transactionId))
        {
            throw new FormatException("'transaction' must contain a transaction ID.");
        }

        return transactionId;
    }

    private static string ReadRequiredString(JsonElement entry, string propertyName)
    {
        if (!entry.TryGetProperty(propertyName, out var property) || property.ValueKind != JsonValueKind.String)
        {
            throw new FormatException($"'{propertyName}' must be a JSON string.");
        }

        return property.GetString()!;
    }
}
