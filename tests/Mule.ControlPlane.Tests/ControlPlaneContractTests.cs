namespace Mule.ControlPlane.Tests;

public sealed class ControlPlaneContractTests
{
    [Theory]
    [InlineData(" orders ", "orders")]
    [InlineData("Production", "Production")]
    public void TypedIdentifiersNormalizeValues(string input, string expected)
    {
        Assert.Equal(expected, ServiceId.From(input).Value);
        Assert.Equal(expected, InstanceId.From(input).Value);
        Assert.Equal(expected, EnvironmentId.From(input).Value);
        Assert.Equal(expected, ContractType.From(input).Value);
    }

    [Fact]
    public void TypedIdentifiersRejectMissingAndOversizedValues()
    {
        Assert.Throws<ArgumentException>(() => ServiceId.From(" "));
        Assert.Throws<ArgumentException>(() => InstanceId.From(null));
        Assert.Throws<ArgumentOutOfRangeException>(() => EnvironmentId.From(new string('a', 257)));
    }

    [Fact]
    public void EnvelopesUseVersionedDefaults()
    {
        var identity = Identity();
        var eventEnvelope = new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Kind = ControlPlaneEventKind.ActionCreated,
            PayloadType = ContractType.From("mule.action-created.v1")
        };
        var command = new ControlPlaneCommandEnvelope
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            PayloadType = ContractType.From("mule.cancel-action.v1")
        };

        Assert.Equal(ControlPlaneEventEnvelope.CurrentContractVersion, eventEnvelope.ContractVersion);
        Assert.Equal(ControlPlaneCommandEnvelope.CurrentContractVersion, command.ContractVersion);
        Assert.Empty(eventEnvelope.Payload);
        Assert.Empty(command.Payload);
        Assert.Empty(eventEnvelope.Metadata);
    }

    [Fact]
    public void ReadModelsExposeStableEmptyCollections()
    {
        var dashboard = new ControlPlaneDashboardSnapshot();
        var page = new ControlPlaneActionPage([], 0, 1, 25);

        Assert.Empty(dashboard.Activity);
        Assert.Empty(dashboard.BacklogByLane);
        Assert.Empty(dashboard.FailuresByActionKey);
        Assert.Empty(page.Items);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("orders"),
        InstanceId = InstanceId.From("orders-1"),
        Environment = EnvironmentId.From("test"),
        ApplicationVersion = "1.0.0"
    };
}
