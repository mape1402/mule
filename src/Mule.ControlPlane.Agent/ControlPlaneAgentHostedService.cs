namespace Mule.ControlPlane.Agent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

internal sealed class ControlPlaneAgentHostedService : BackgroundService
{
    private readonly IControlPlaneJournal _journal;
    private readonly IControlPlaneTransport _transport;
    private readonly IControlPlaneTransport[] _transports;
    private readonly IControlPlaneAuthorizationPolicy _authorization;
    private readonly ControlPlaneCommandReceiptStore _receipts;
    private readonly ControlPlaneJournalSignal _signal;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly MuleControlPlaneAgentOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ControlPlaneAgentHostedService> _logger;

    public ControlPlaneAgentHostedService(
        IControlPlaneJournal journal,
        IControlPlaneTransport transport,
        IControlPlaneAuthorizationPolicy authorization,
        ControlPlaneCommandReceiptStore receipts,
        ControlPlaneJournalSignal signal,
        IServiceScopeFactory scopeFactory,
        IOptions<MuleControlPlaneAgentOptions> options,
        TimeProvider timeProvider,
        ILogger<ControlPlaneAgentHostedService> logger,
        IEnumerable<IControlPlaneReplicaTransport> replicaTransports = null)
    {
        _journal = journal;
        _transport = transport;
        _authorization = authorization;
        _receipts = receipts;
        _signal = signal;
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _timeProvider = timeProvider;
        _logger = logger;
        _transports = new[] { transport }
            .Concat(replicaTransports?.Cast<IControlPlaneTransport>() ?? [])
            .ToArray();
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var workers = new Task[_transports.Length + 1];
        workers[0] = DispatchEventsAsync(stoppingToken);
        for (var index = 0; index < _transports.Length; index++)
            workers[index + 1] = ProcessCommandsAsync(_transports[index], stoppingToken);
        return Task.WhenAll(workers);
    }

    private async Task DispatchEventsAsync(CancellationToken cancellationToken)
    {
        var nextHeartbeat = DateTimeOffset.MinValue;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var events = await _journal.ReadPendingAsync(Math.Max(1, _options.BatchSize), cancellationToken);
                if (events.Count > 0)
                {
                    foreach (var batch in events.GroupBy(item => item.Agent))
                    {
                        var payload = batch.ToArray();
                        var acknowledgement = await SendEventsAsync(batch.Key, payload, cancellationToken);
                        await _journal.AcknowledgeAsync(acknowledgement, cancellationToken);
                    }
                    continue;
                }

                var now = _timeProvider.GetUtcNow();
                if (now >= nextHeartbeat)
                {
                    var state = await _journal.GetStateAsync(cancellationToken);
                    var heartbeat = new ControlPlaneHeartbeat
                    {
                        Agent = _options.Identity,
                        SentOnUtc = now,
                        LastAcknowledgedSequence = state.LastAcknowledgedSequence,
                        PendingJournalEntries = state.PendingEntries,
                        OldestJournalEntryOnUtc = state.OldestPendingOnUtc
                    };
                    await SendHeartbeatAsync(heartbeat, cancellationToken);
                    nextHeartbeat = now.Add(Normalize(_options.HeartbeatInterval, TimeSpan.FromSeconds(30)));
                }
                await _signal.WaitAsync(Normalize(_options.DispatchInterval, TimeSpan.FromSeconds(2)), cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception exception)
            {
                _logger.LogWarning(exception, "Mule Control Plane agent event dispatch failed.");
                await Task.Delay(Normalize(_options.ReconnectDelay, TimeSpan.FromSeconds(5)), cancellationToken);
            }
        }
    }

    private async ValueTask<ControlPlaneEventAck> SendEventsAsync(
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken)
    {
        if (_transports.Length == 1)
            return await _transport.SendEventsAsync(agent, events, cancellationToken);

        var dispatches = new Task<ControlPlaneEventAck>[_transports.Length];
        for (var index = 0; index < _transports.Length; index++)
            dispatches[index] = DispatchEventsAsync(_transports[index], agent, events, cancellationToken);
        var acknowledgements = await Task.WhenAll(dispatches);
        for (var index = 1; index < acknowledgements.Length; index++)
            EnsureHandled(events, acknowledgements[index]);
        return acknowledgements[0];
    }

    private async ValueTask SendHeartbeatAsync(
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken)
    {
        if (_transports.Length == 1)
        {
            await _transport.SendHeartbeatAsync(heartbeat, cancellationToken);
            return;
        }

        var dispatches = new Task[_transports.Length];
        for (var index = 0; index < _transports.Length; index++)
            dispatches[index] = DispatchHeartbeatAsync(_transports[index], heartbeat, cancellationToken);
        await Task.WhenAll(dispatches);
    }

    private static async Task<ControlPlaneEventAck> DispatchEventsAsync(
        IControlPlaneTransport transport,
        ControlPlaneAgentIdentity agent,
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        CancellationToken cancellationToken)
        => await transport.SendEventsAsync(agent, events, cancellationToken);

    private static async Task DispatchHeartbeatAsync(
        IControlPlaneTransport transport,
        ControlPlaneHeartbeat heartbeat,
        CancellationToken cancellationToken)
        => await transport.SendHeartbeatAsync(heartbeat, cancellationToken);

    private static void EnsureHandled(
        IReadOnlyCollection<ControlPlaneEventEnvelope> events,
        ControlPlaneEventAck acknowledgement)
    {
        var handled = acknowledgement.AcceptedEventIds
            .Concat(acknowledgement.RejectedEventIds)
            .ToHashSet();
        if (events.Any(item => !handled.Contains(item.EventId)))
            throw new InvalidOperationException("A Control Plane replica did not acknowledge every dispatched event.");
    }

    private async Task ProcessCommandsAsync(IControlPlaneTransport transport, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await foreach (var command in transport.ReadCommandsAsync(_options.Identity, cancellationToken))
                    await ExecuteTransportCommandAsync(transport, command, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception exception)
            {
                _logger.LogWarning(exception, "Mule Control Plane agent command stream failed.");
                await Task.Delay(Normalize(_options.ReconnectDelay, TimeSpan.FromSeconds(5)), cancellationToken);
            }
        }
    }

    private ValueTask ExecuteCommandAsync(
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken)
        => ExecuteTransportCommandAsync(_transport, command, cancellationToken);

    private async ValueTask ExecuteTransportCommandAsync(
        IControlPlaneTransport transport,
        ControlPlaneCommandEnvelope command,
        CancellationToken cancellationToken)
    {
        var existing = await _receipts.FindAsync(command.CommandId, cancellationToken);
        if (existing != null)
        {
            var rebound = existing with { Agent = _options.Identity, DispatchToken = command.DispatchToken };
            await _receipts.SaveAsync(rebound, cancellationToken);
            await transport.SendCommandResultAsync(rebound, cancellationToken);
            return;
        }

        if (!await _authorization.CanExecuteAsync(command, cancellationToken))
        {
            await CompleteCommandAsync(transport, command, ControlPlaneCommandStatus.Rejected, "authorization_denied", "Command authorization was denied.", cancellationToken);
            return;
        }

        if (command.ExpiresOnUtc is { } expiration && expiration <= _timeProvider.GetUtcNow())
        {
            await CompleteCommandAsync(transport, command, ControlPlaneCommandStatus.Expired, "command_expired", "The command expired before execution.", cancellationToken);
            return;
        }

        try
        {
            using var scope = _scopeFactory.CreateScope();
            var handlers = scope.ServiceProvider.GetServices<IControlPlaneCommandHandler>()
                .Where(handler => handler.Kind == command.Kind)
                .Take(2)
                .ToArray();
            if (handlers.Length == 0)
            {
                await CompleteCommandAsync(transport, command, ControlPlaneCommandStatus.Rejected, "unsupported_command", "The command kind is not supported.", cancellationToken);
                return;
            }
            if (handlers.Length > 1)
            {
                await CompleteCommandAsync(transport, command, ControlPlaneCommandStatus.Failed, "ambiguous_command_handler", "More than one handler is registered for the command kind.", cancellationToken);
                return;
            }

            var execution = await handlers[0].ExecuteAsync(command, cancellationToken);
            var status = IsTerminal(execution.Status) ? execution.Status : ControlPlaneCommandStatus.Failed;
            await CompleteCommandAsync(
                transport,
                command,
                status,
                status == execution.Status ? execution.ErrorCode : "invalid_handler_result",
                status == execution.Status ? execution.Message : "The command handler returned a non-terminal status.",
                cancellationToken,
                execution.Payload);
        }
        catch (Exception exception)
        {
            _logger.LogError(exception, "Control Plane command {ControlPlaneCommandId} failed.", command.CommandId);
            await CompleteCommandAsync(transport, command, ControlPlaneCommandStatus.Failed, "execution_failed", exception.Message, cancellationToken);
        }
    }

    private async ValueTask CompleteCommandAsync(
        IControlPlaneTransport transport,
        ControlPlaneCommandEnvelope command,
        ControlPlaneCommandStatus status,
        string errorCode,
        string message,
        CancellationToken cancellationToken,
        byte[] payload = null)
    {
        var result = new ControlPlaneCommandResult
        {
            CommandId = command.CommandId,
            Agent = _options.Identity,
            Status = status,
            OccurredOnUtc = _timeProvider.GetUtcNow(),
            ErrorCode = errorCode,
            Message = message,
            Payload = payload ?? Array.Empty<byte>(),
            DispatchToken = command.DispatchToken
        };
        await _receipts.SaveAsync(result, cancellationToken);
        await transport.SendCommandResultAsync(result, cancellationToken);
    }

    private static TimeSpan Normalize(TimeSpan value, TimeSpan fallback) => value <= TimeSpan.Zero ? fallback : value;

    private static bool IsTerminal(ControlPlaneCommandStatus status)
        => status is ControlPlaneCommandStatus.Completed or ControlPlaneCommandStatus.Failed
            or ControlPlaneCommandStatus.Rejected or ControlPlaneCommandStatus.Expired;
}
