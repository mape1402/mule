namespace Mule.ControlPlane.Tests;

using Google.Protobuf;
using Mule.ControlPlane.Transport.Grpc;
using Mule.ControlPlane.Transport.Grpc.Protocol;

public sealed class GrpcControlPlaneMapperTests
{
    [Fact]
    public void AgentAndEventMappingsHandleOptionalValues()
    {
        var identity = Identity();
        var identityMessage = GrpcControlPlaneMapper.ToMessage(identity);
        var restoredIdentity = GrpcControlPlaneMapper.ToModel(identityMessage);
        Assert.Null(restoredIdentity.ApplicationVersion);
        Assert.Empty(restoredIdentity.Capabilities);

        var envelope = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = 7,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.created.v1"),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            Metadata = new Dictionary<string, string> { ["tenant"] = "north" }
        };
        var message = GrpcControlPlaneMapper.ToMessage(envelope);
        var restored = GrpcControlPlaneMapper.ToModel(message);
        Assert.Equal(Ulid.Empty, restored.ActionId);
        Assert.Equal(default, restored.ActionKey);
        Assert.Null(restored.Lane);
        Assert.Null(restored.CorrelationId);
        Assert.Equal("north", restored.Metadata["tenant"]);

        message.ActionId = Ulid.NewUlid().ToString();
        message.ActionKey = "billing.capture";
        message.Lane = "payments";
        message.CorrelationId = "correlation";
        restored = GrpcControlPlaneMapper.ToModel(message);
        Assert.NotEqual(Ulid.Empty, restored.ActionId);
        Assert.Equal(ActionKey.From("billing.capture"), restored.ActionKey);
        Assert.Equal("payments", restored.Lane);
    }

    [Fact]
    public void HeartbeatMappingHandlesPresentAndMissingOldestEntry()
    {
        var now = DateTimeOffset.UtcNow;
        var heartbeat = new ControlPlaneHeartbeat
        {
            Agent = Identity(),
            SentOnUtc = now,
            PendingJournalEntries = 2
        };
        var withoutOldest = GrpcControlPlaneMapper.ToModel(GrpcControlPlaneMapper.ToMessage(heartbeat));
        Assert.Null(withoutOldest.OldestJournalEntryOnUtc);

        var oldest = now.AddMinutes(-1);
        var withOldest = GrpcControlPlaneMapper.ToModel(GrpcControlPlaneMapper.ToMessage(heartbeat with
        {
            OldestJournalEntryOnUtc = oldest
        }));
        Assert.Equal(oldest.ToUnixTimeMilliseconds(), withOldest.OldestJournalEntryOnUtc?.ToUnixTimeMilliseconds());
    }

    [Fact]
    public void CommandMappingHandlesAllOptionalValues()
    {
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            PayloadType = ContractType.From("mule.cancel.v1"),
            CreatedOnUtc = now
        };
        var empty = GrpcControlPlaneMapper.ToModel(GrpcControlPlaneMapper.ToMessage(command));
        Assert.Null(empty.TargetInstanceId);
        Assert.Null(empty.ExpiresOnUtc);
        Assert.Null(empty.RequestedBy);
        Assert.Null(empty.Reason);
        Assert.Equal(Ulid.Empty, empty.DispatchToken);

        var expires = now.AddMinutes(1);
        var dispatch = Ulid.NewUlid();
        var full = GrpcControlPlaneMapper.ToModel(GrpcControlPlaneMapper.ToMessage(command with
        {
            TargetInstanceId = identity.InstanceId,
            ExpiresOnUtc = expires,
            RequestedBy = "operator",
            Reason = "maintenance",
            DispatchToken = dispatch
        }));
        Assert.Equal(identity.InstanceId, full.TargetInstanceId);
        Assert.Equal(expires.ToUnixTimeMilliseconds(), full.ExpiresOnUtc?.ToUnixTimeMilliseconds());
        Assert.Equal(dispatch, full.DispatchToken);
    }

    [Fact]
    public void CommandResultMappingPreservesPayloadAndOptionalValues()
    {
        var result = new ControlPlaneCommandResult
        {
            CommandId = Ulid.NewUlid(),
            Status = ControlPlaneCommandStatus.Completed,
            Agent = Identity(),
            OccurredOnUtc = DateTimeOffset.UtcNow,
            Payload = [1, 2]
        };
        var empty = GrpcControlPlaneMapper.ToModel(GrpcControlPlaneMapper.ToMessage(result));
        Assert.Null(empty.ErrorCode);
        Assert.Null(empty.Message);
        Assert.Equal(Ulid.Empty, empty.DispatchToken);
        Assert.Equal([1, 2], empty.Payload);

        var message = GrpcControlPlaneMapper.ToMessage(result with
        {
            ErrorCode = "code",
            Message = "message",
            DispatchToken = Ulid.NewUlid()
        });
        Assert.NotEmpty(message.DispatchToken);
        Assert.Equal("code", GrpcControlPlaneMapper.ToModel(message).ErrorCode);
    }

    [Fact]
    public void ProtocolMessagesWithEmptyStringsMapToNulls()
    {
        var heartbeat = new HeartbeatMessage
        {
            Agent = GrpcControlPlaneMapper.ToMessage(Identity()),
            SentUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };
        Assert.Null(GrpcControlPlaneMapper.ToModel(heartbeat).OldestJournalEntryOnUtc);

        var result = new CommandResultMessage
        {
            CommandId = Ulid.NewUlid().ToString(),
            Agent = GrpcControlPlaneMapper.ToMessage(Identity()),
            OccurredUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            Payload = ByteString.Empty
        };
        Assert.Null(GrpcControlPlaneMapper.ToModel(result).Message);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("grpc"),
        Environment = EnvironmentId.From("test"),
        InstanceId = InstanceId.From("grpc-1")
    };
}
