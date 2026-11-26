namespace Mule.ControlPlane.Transport.Grpc;

using Google.Protobuf;
using Mule.ControlPlane.Transport.Grpc.Protocol;

internal static class GrpcControlPlaneMapper
{
    public static AgentIdentityMessage ToMessage(ControlPlaneAgentIdentity value)
    {
        var result = new AgentIdentityMessage
        {
            ServiceId = value.ServiceId.Value,
            InstanceId = value.InstanceId.Value,
            Environment = value.Environment.Value,
            ApplicationVersion = value.ApplicationVersion ?? string.Empty
        };
        result.Capabilities.AddRange(value.Capabilities);
        return result;
    }

    public static ControlPlaneAgentIdentity ToModel(AgentIdentityMessage value) => new()
    {
        ServiceId = ServiceId.From(value.ServiceId),
        InstanceId = InstanceId.From(value.InstanceId),
        Environment = EnvironmentId.From(value.Environment),
        ApplicationVersion = Empty(value.ApplicationVersion),
        Capabilities = value.Capabilities.ToArray()
    };

    public static EventMessage ToMessage(ControlPlaneEventEnvelope value)
    {
        var result = new EventMessage
        {
            EventId = value.EventId.ToString(),
            ContractVersion = value.ContractVersion,
            Agent = ToMessage(value.Agent),
            Sequence = value.Sequence,
            Kind = (int)value.Kind,
            PayloadType = value.PayloadType.Value,
            PayloadVersion = value.PayloadVersion,
            Payload = ByteString.CopyFrom(value.Payload),
            OccurredUnixMs = value.OccurredOnUtc.ToUnixTimeMilliseconds(),
            ActionId = value.ActionId == Ulid.Empty ? string.Empty : value.ActionId.ToString(),
            ActionKey = value.ActionKey.Value ?? string.Empty,
            Lane = value.Lane ?? string.Empty,
            CorrelationId = value.CorrelationId ?? string.Empty
        };
        foreach (var pair in value.Metadata)
            result.Metadata[pair.Key] = pair.Value;
        return result;
    }

    public static ControlPlaneEventEnvelope ToModel(EventMessage value) => new()
    {
        EventId = Ulid.Parse(value.EventId),
        ContractVersion = value.ContractVersion,
        Agent = ToModel(value.Agent),
        Sequence = value.Sequence,
        Kind = (ControlPlaneEventKind)value.Kind,
        PayloadType = ContractType.From(value.PayloadType),
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload.ToByteArray(),
        OccurredOnUtc = DateTimeOffset.FromUnixTimeMilliseconds(value.OccurredUnixMs),
        ActionId = string.IsNullOrWhiteSpace(value.ActionId) ? Ulid.Empty : Ulid.Parse(value.ActionId),
        ActionKey = string.IsNullOrWhiteSpace(value.ActionKey) ? default : ActionKey.From(value.ActionKey),
        Lane = Empty(value.Lane),
        CorrelationId = Empty(value.CorrelationId),
        Metadata = value.Metadata.ToDictionary()
    };

    public static HeartbeatMessage ToMessage(ControlPlaneHeartbeat value) => new()
    {
        Agent = ToMessage(value.Agent),
        SentUnixMs = value.SentOnUtc.ToUnixTimeMilliseconds(),
        LastAcknowledgedSequence = value.LastAcknowledgedSequence,
        PendingJournalEntries = value.PendingJournalEntries,
        HasOldestJournalEntry = value.OldestJournalEntryOnUtc.HasValue,
        OldestJournalEntryUnixMs = value.OldestJournalEntryOnUtc?.ToUnixTimeMilliseconds() ?? 0
    };

    public static ControlPlaneHeartbeat ToModel(HeartbeatMessage value) => new()
    {
        Agent = ToModel(value.Agent),
        SentOnUtc = DateTimeOffset.FromUnixTimeMilliseconds(value.SentUnixMs),
        LastAcknowledgedSequence = value.LastAcknowledgedSequence,
        PendingJournalEntries = value.PendingJournalEntries,
        OldestJournalEntryOnUtc = value.HasOldestJournalEntry
            ? DateTimeOffset.FromUnixTimeMilliseconds(value.OldestJournalEntryUnixMs)
            : null
    };

    public static CommandMessage ToMessage(ControlPlaneCommandEnvelope value) => new()
    {
        CommandId = value.CommandId.ToString(),
        ContractVersion = value.ContractVersion,
        Kind = (int)value.Kind,
        ServiceId = value.ServiceId.Value,
        Environment = value.Environment.Value,
        TargetInstanceId = value.TargetInstanceId?.Value ?? string.Empty,
        PayloadType = value.PayloadType.Value,
        PayloadVersion = value.PayloadVersion,
        Payload = ByteString.CopyFrom(value.Payload),
        CreatedUnixMs = value.CreatedOnUtc.ToUnixTimeMilliseconds(),
        HasExpiration = value.ExpiresOnUtc.HasValue,
        ExpiresUnixMs = value.ExpiresOnUtc?.ToUnixTimeMilliseconds() ?? 0,
        RequestedBy = value.RequestedBy ?? string.Empty,
        Reason = value.Reason ?? string.Empty,
        DispatchToken = value.DispatchToken == Ulid.Empty ? string.Empty : value.DispatchToken.ToString()
    };

    public static ControlPlaneCommandEnvelope ToModel(CommandMessage value) => new()
    {
        CommandId = Ulid.Parse(value.CommandId),
        ContractVersion = value.ContractVersion,
        Kind = (ControlPlaneCommandKind)value.Kind,
        ServiceId = ServiceId.From(value.ServiceId),
        Environment = EnvironmentId.From(value.Environment),
        TargetInstanceId = string.IsNullOrWhiteSpace(value.TargetInstanceId) ? null : InstanceId.From(value.TargetInstanceId),
        PayloadType = ContractType.From(value.PayloadType),
        PayloadVersion = value.PayloadVersion,
        Payload = value.Payload.ToByteArray(),
        CreatedOnUtc = DateTimeOffset.FromUnixTimeMilliseconds(value.CreatedUnixMs),
        ExpiresOnUtc = value.HasExpiration ? DateTimeOffset.FromUnixTimeMilliseconds(value.ExpiresUnixMs) : null,
        RequestedBy = Empty(value.RequestedBy),
        Reason = Empty(value.Reason),
        DispatchToken = string.IsNullOrWhiteSpace(value.DispatchToken) ? Ulid.Empty : Ulid.Parse(value.DispatchToken)
    };

    public static CommandResultMessage ToMessage(ControlPlaneCommandResult value) => new()
    {
        CommandId = value.CommandId.ToString(),
        Status = (int)value.Status,
        Agent = ToMessage(value.Agent),
        OccurredUnixMs = value.OccurredOnUtc.ToUnixTimeMilliseconds(),
        ErrorCode = value.ErrorCode ?? string.Empty,
        Message = value.Message ?? string.Empty,
        Payload = ByteString.CopyFrom(value.Payload),
        DispatchToken = value.DispatchToken == Ulid.Empty ? string.Empty : value.DispatchToken.ToString()
    };

    public static ControlPlaneCommandResult ToModel(CommandResultMessage value) => new()
    {
        CommandId = Ulid.Parse(value.CommandId),
        Status = (ControlPlaneCommandStatus)value.Status,
        Agent = ToModel(value.Agent),
        OccurredOnUtc = DateTimeOffset.FromUnixTimeMilliseconds(value.OccurredUnixMs),
        ErrorCode = Empty(value.ErrorCode),
        Message = Empty(value.Message),
        Payload = value.Payload.ToByteArray(),
        DispatchToken = string.IsNullOrWhiteSpace(value.DispatchToken) ? Ulid.Empty : Ulid.Parse(value.DispatchToken)
    };

    private static string Empty(string value) => string.IsNullOrEmpty(value) ? null : value;
}
