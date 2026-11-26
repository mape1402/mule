namespace Mule.ControlPlane.Tests;

using System.Text.Json;
using Mule.ControlPlane.Agent;
using NSubstitute;

public sealed class BuiltInCommandHandlerTests
{
    [Theory]
    [InlineData(MuleCancellationOutcome.Cancelled, ControlPlaneCommandStatus.Completed)]
    [InlineData(MuleCancellationOutcome.AlreadyCancelled, ControlPlaneCommandStatus.Completed)]
    [InlineData(MuleCancellationOutcome.NotFound, ControlPlaneCommandStatus.Rejected)]
    [InlineData(MuleCancellationOutcome.TooLate, ControlPlaneCommandStatus.Rejected)]
    public async Task CancelHandlerMapsStorageOutcomes(
        MuleCancellationOutcome outcome,
        ControlPlaneCommandStatus expected)
    {
        var actionId = Ulid.NewUlid();
        var cancellation = Substitute.For<IMuleCancellationService>();
        cancellation.CancelAsync(actionId, Arg.Any<CancellationToken>())
            .Returns(new MuleCancellationResult(actionId, outcome));
        var handler = new CancelActionControlPlaneCommandHandler(cancellation);

        var result = await handler.ExecuteAsync(Command(
            ControlPlaneCommandKind.CancelAction,
            JsonSerializer.SerializeToUtf8Bytes(new CancelActionCommand(actionId))));

        Assert.Equal(expected, result.Status);
        Assert.Equal(outcome.ToString(), result.Message);
    }

    [Theory]
    [InlineData(MuleReplayOutcome.Scheduled, ControlPlaneCommandStatus.Completed)]
    [InlineData(MuleReplayOutcome.AlreadyScheduled, ControlPlaneCommandStatus.Completed)]
    [InlineData(MuleReplayOutcome.NotFound, ControlPlaneCommandStatus.Rejected)]
    [InlineData(MuleReplayOutcome.NotEligible, ControlPlaneCommandStatus.Rejected)]
    public async Task ReplayHandlerMapsStorageOutcomes(
        MuleReplayOutcome outcome,
        ControlPlaneCommandStatus expected)
    {
        var actionId = Ulid.NewUlid();
        var requestId = Ulid.NewUlid();
        var replay = Substitute.For<IMuleReplayService>();
        replay.ReplayAsync(actionId, Arg.Is<MuleReplayRequest>(request =>
                request.RequestId == requestId
                && request.RequestedBy == "operator"
                && request.Reason == "retry"
                && request.AllowParallelReplay),
                Arg.Any<CancellationToken>())
            .Returns(new MuleReplayResult { Outcome = outcome });
        var handler = new ReplayActionControlPlaneCommandHandler(replay);

        var result = await handler.ExecuteAsync(Command(
            ControlPlaneCommandKind.ReplayAction,
            JsonSerializer.SerializeToUtf8Bytes(new ReplayActionCommand(
                actionId, requestId, "operator", "retry", DateTimeOffset.UtcNow, true))));

        Assert.Equal(expected, result.Status);
        Assert.Equal(outcome.ToString(), result.Message);
    }

    [Fact]
    public async Task BuiltInHandlersRejectNullJsonPayloads()
    {
        var cancellation = new CancelActionControlPlaneCommandHandler(Substitute.For<IMuleCancellationService>());
        var replay = new ReplayActionControlPlaneCommandHandler(Substitute.For<IMuleReplayService>());
        var payload = "null"u8.ToArray();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            cancellation.ExecuteAsync(Command(ControlPlaneCommandKind.CancelAction, payload)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            replay.ExecuteAsync(Command(ControlPlaneCommandKind.ReplayAction, payload)).AsTask());
    }

    private static ControlPlaneCommandEnvelope Command(ControlPlaneCommandKind kind, byte[] payload) => new()
    {
        CommandId = Ulid.NewUlid(),
        Kind = kind,
        ServiceId = ServiceId.From("billing"),
        Environment = EnvironmentId.From("test"),
        PayloadType = ContractType.From("mule.command.v1"),
        Payload = payload,
        CreatedOnUtc = DateTimeOffset.UtcNow
    };
}
