namespace Mule.Governance;

using System.Collections.Concurrent;
using Microsoft.Extensions.Options;

internal sealed class MuleGovernanceCoordinator : IMuleGovernanceDiagnostics, IMuleGovernanceManager
{
    private readonly MuleGovernanceOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, PolicyState> _states = new(StringComparer.Ordinal);

    public MuleGovernanceCoordinator(IOptions<MuleGovernanceOptions> options, TimeProvider timeProvider)
    {
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public AdmissionResult TryAcquire(DurableAction action)
    {
        ArgumentNullException.ThrowIfNull(action);
        var now = _timeProvider.GetUtcNow();
        var acquired = new List<(string Key, PolicyState State)>();

        foreach (var (key, policy) in _options.Resolve(action))
        {
            var state = _states.GetOrAdd(key, _ => new PolicyState(policy, now));
            var rejection = state.TryAcquire(now);
            if (rejection != null)
            {
                foreach (var item in acquired)
                    item.State.ReleaseWithoutOutcome();
                return new AdmissionResult(false, key, rejection.Reason, rejection.RetryOnUtc, null);
            }
            acquired.Add((key, state));
        }

        return new AdmissionResult(true, null, null, default, new AdmissionLease(acquired, now));
    }

    public MuleGovernanceSnapshot GetSnapshot()
    {
        var now = _timeProvider.GetUtcNow();
        foreach (var (key, policy) in _options.Configured())
            _states.GetOrAdd(key, _ => new PolicyState(policy, now));
        return new(
            _states.OrderBy(x => x.Key, StringComparer.Ordinal)
                .Select(x => x.Value.Snapshot(MuleGovernancePolicyKey.Parse(x.Key)))
                .ToArray(),
            now);
    }

    public ValueTask SetConcurrencyLimitAsync(
        MuleGovernancePolicyKey key,
        int? limit,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (limit < 1) throw new ArgumentOutOfRangeException(nameof(limit));
        GetConfiguredState(key).SetConcurrencyLimit(limit);
        return ValueTask.CompletedTask;
    }

    public ValueTask SetPausedAsync(
        MuleGovernancePolicyKey key,
        bool paused,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        GetConfiguredState(key).SetPaused(paused);
        return ValueTask.CompletedTask;
    }

    public ValueTask ResetCircuitAsync(
        MuleGovernancePolicyKey key,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        GetConfiguredState(key).ResetCircuit();
        return ValueTask.CompletedTask;
    }

    private PolicyState GetConfiguredState(MuleGovernancePolicyKey key)
    {
        if (string.IsNullOrWhiteSpace(key.Value))
            throw new ArgumentException("Governance policy key is required.", nameof(key));
        var configured = _options.Configured().FirstOrDefault(x => string.Equals(x.Key, key.Value, StringComparison.Ordinal));
        if (configured.Policy == null)
            throw new KeyNotFoundException($"Governance policy '{key}' is not configured.");
        return _states.GetOrAdd(key.Value, _ => new PolicyState(configured.Policy, _timeProvider.GetUtcNow()));
    }

    internal sealed record AdmissionResult(
        bool Accepted,
        string PolicyKey,
        string Reason,
        DateTimeOffset RetryOnUtc,
        AdmissionLease Lease);

    internal sealed class AdmissionLease : IDisposable
    {
        private IReadOnlyCollection<(string Key, PolicyState State)> _states;
        private readonly DateTimeOffset _startedOnUtc;

        public AdmissionLease(
            IReadOnlyCollection<(string Key, PolicyState State)> states,
            DateTimeOffset startedOnUtc)
        {
            _states = states;
            _startedOnUtc = startedOnUtc;
        }

        public IReadOnlyCollection<(string Key, DateTimeOffset OpenUntilUtc)> Report(
            bool succeeded,
            DateTimeOffset completedOnUtc)
        {
            var opened = new List<(string, DateTimeOffset)>();
            foreach (var (key, state) in _states ?? Array.Empty<(string, PolicyState)>())
            {
                if (state.Release(succeeded, completedOnUtc, completedOnUtc - _startedOnUtc) is { } openUntil)
                    opened.Add((key, openUntil));
            }
            _states = null;
            return opened;
        }

        public void Dispose()
        {
            foreach (var item in Interlocked.Exchange(ref _states, null) ?? Array.Empty<(string, PolicyState)>())
                item.State.ReleaseWithoutOutcome();
        }
    }

    internal sealed class PolicyState
    {
        private readonly object _gate = new();
        private readonly MuleGovernancePolicy _policy;
        private int _active;
        private int _limit;
        private int _successes;
        private int _failures;
        private double _tokens;
        private DateTimeOffset _lastRefill;
        private DateTimeOffset? _circuitOpenUntil;
        private long _admitted;
        private long _throttled;
        private long _rejectedByCircuit;
        private int? _overrideLimit;
        private bool _paused;

        public PolicyState(MuleGovernancePolicy policy, DateTimeOffset now)
        {
            _policy = policy;
            _limit = policy.AdaptiveConcurrency
                ? policy.InitialConcurrency
                : policy.MaxConcurrency;
            _tokens = policy.BurstCapacity;
            _lastRefill = now;
        }

        public Rejection TryAcquire(DateTimeOffset now)
        {
            lock (_gate)
            {
                if (_paused)
                {
                    _throttled++;
                    return new Rejection("paused", now.Add(_policy.CapacityRetryDelay));
                }
                if (_circuitOpenUntil is { } openUntil)
                {
                    if (openUntil > now)
                    {
                        _rejectedByCircuit++;
                        return new Rejection("circuit-open", openUntil);
                    }
                    _circuitOpenUntil = null;
                    _failures = 0;
                }

                var limit = _overrideLimit ?? (_policy.AdaptiveConcurrency ? _limit : _policy.MaxConcurrency);
                if (limit > 0 && _active >= limit)
                {
                    _throttled++;
                    return new Rejection("concurrency-limit", now.Add(_policy.CapacityRetryDelay));
                }

                if (_policy.RequestsPerSecond > 0)
                {
                    Refill(now);
                    if (_tokens < 1)
                    {
                        _throttled++;
                        var seconds = (1 - _tokens) / _policy.RequestsPerSecond;
                        return new Rejection("rate-limit", now.AddSeconds(seconds));
                    }
                    _tokens -= 1;
                }

                _active++;
                _admitted++;
                return null;
            }
        }

        public DateTimeOffset? Release(bool succeeded, DateTimeOffset now, TimeSpan duration)
        {
            lock (_gate)
            {
                if (_active > 0) _active--;
                if (succeeded)
                {
                    _failures = 0;
                    if (_policy.AdaptiveConcurrency && ++_successes >= _policy.IncreaseEverySuccesses)
                    {
                        _limit = Math.Min(_policy.MaximumConcurrency, _limit + 1);
                        _successes = 0;
                    }
                    return null;
                }

                _successes = 0;
                _failures++;
                if (_policy.AdaptiveConcurrency)
                    _limit = Math.Max(_policy.MinimumConcurrency, Math.Max(1, _limit / 2));
                if (_policy.CircuitFailureThreshold <= 0 || _failures < _policy.CircuitFailureThreshold)
                    return null;

                _circuitOpenUntil = now.Add(_policy.CircuitBreakDuration);
                return _circuitOpenUntil;
            }
        }

        public void ReleaseWithoutOutcome()
        {
            lock (_gate)
            {
                if (_active > 0) _active--;
            }
        }

        public MuleGovernancePolicySnapshot Snapshot(MuleGovernancePolicyKey key)
        {
            lock (_gate)
                return new MuleGovernancePolicySnapshot(
                    key,
                    _active,
                    _overrideLimit ?? (_policy.AdaptiveConcurrency ? _limit : _policy.MaxConcurrency),
                    _tokens,
                    _failures,
                    _circuitOpenUntil,
                    _admitted,
                    _throttled,
                    _rejectedByCircuit,
                    _paused);
        }

        public void SetConcurrencyLimit(int? limit)
        {
            lock (_gate) _overrideLimit = limit;
        }

        public void SetPaused(bool paused)
        {
            lock (_gate) _paused = paused;
        }

        public void ResetCircuit()
        {
            lock (_gate)
            {
                _circuitOpenUntil = null;
                _failures = 0;
            }
        }

        private void Refill(DateTimeOffset now)
        {
            var elapsed = Math.Max(0, (now - _lastRefill).TotalSeconds);
            _tokens = Math.Min(_policy.BurstCapacity, _tokens + elapsed * _policy.RequestsPerSecond);
            _lastRefill = now;
        }
    }

    internal sealed record Rejection(string Reason, DateTimeOffset RetryOnUtc);
}
