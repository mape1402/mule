namespace Mule.Governance.ControlPlane;

using System.Text.Json;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Mule.ControlPlane.Agent;

internal sealed class MuleGovernanceSnapshotPublisher : BackgroundService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly IMuleGovernanceDiagnostics _diagnostics;
    private readonly IControlPlaneJournal _journal;
    private readonly ControlPlaneJournalSignal _signal;
    private readonly ControlPlaneAgentIdentity _identity;
    private readonly MuleGovernanceControlPlaneOptions _options;
    private readonly TimeProvider _timeProvider;

    public MuleGovernanceSnapshotPublisher(
        IMuleGovernanceDiagnostics diagnostics,
        IControlPlaneJournal journal,
        ControlPlaneJournalSignal signal,
        IOptions<MuleControlPlaneAgentOptions> agentOptions,
        IOptions<MuleGovernanceControlPlaneOptions> options,
        TimeProvider timeProvider)
    {
        _diagnostics = diagnostics ?? throw new ArgumentNullException(nameof(diagnostics));
        _journal = journal ?? throw new ArgumentNullException(nameof(journal));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _identity = agentOptions?.Value.Identity ?? throw new InvalidOperationException("A Control Plane agent identity is required.");
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => RunAsync(stoppingToken);

    internal async Task RunAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await PublishAsync(stoppingToken);
            await Task.Delay(NormalizeInterval(_options.SnapshotInterval), _timeProvider, stoppingToken);
        }
    }

    internal async ValueTask PublishAsync(CancellationToken cancellationToken = default)
    {
        var snapshot = _diagnostics.GetSnapshot();
        var payload = new MuleGovernanceSnapshotPayload(
            snapshot.Policies.Select(item => new MuleGovernancePolicyPayload(
                item.Key.Value,
                item.Active,
                item.ConcurrencyLimit,
                item.AvailableTokens,
                item.ConsecutiveFailures,
                item.CircuitOpenUntilUtc,
                item.Admitted,
                item.Throttled,
                item.RejectedByCircuit,
                item.Paused)).ToArray(),
            snapshot.CapturedOnUtc);
        await _journal.AppendAsync(new ControlPlaneEventEnvelope
        {
            EventId = Ulid.NewUlid(),
            Agent = _identity,
            Kind = ControlPlaneEventKind.Extension,
            PayloadType = MuleGovernanceControlPlaneContracts.Snapshot,
            Payload = JsonSerializer.SerializeToUtf8Bytes(payload, Json),
            OccurredOnUtc = _timeProvider.GetUtcNow()
        }, cancellationToken);
        _signal.Pulse();
    }

    private static TimeSpan NormalizeInterval(TimeSpan value)
        => value < TimeSpan.FromMilliseconds(250) ? TimeSpan.FromMilliseconds(250) : value;
}
