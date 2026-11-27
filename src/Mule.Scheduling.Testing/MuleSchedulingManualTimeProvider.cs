namespace Mule.Scheduling.Testing;

public sealed class MuleSchedulingManualTimeProvider : TimeProvider
{
    private readonly object _gate = new();
    private readonly List<ManualTimer> _timers = [];
    private DateTimeOffset _utcNow;

    public MuleSchedulingManualTimeProvider()
        : this(DateTimeOffset.UtcNow)
    {
    }

    public MuleSchedulingManualTimeProvider(DateTimeOffset utcNow)
        => _utcNow = utcNow.ToUniversalTime();

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate) return _utcNow;
    }

    public override long GetTimestamp() => GetUtcNow().UtcTicks;

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    public void SetUtcNow(DateTimeOffset utcNow)
    {
        lock (_gate)
        {
            var normalized = utcNow.ToUniversalTime();
            if (normalized < _utcNow) throw new ArgumentOutOfRangeException(nameof(utcNow), "Manual time cannot move backwards.");
            _utcNow = normalized;
        }
        FireDueTimers();
    }

    public void Advance(TimeSpan amount)
    {
        if (amount < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(amount), "Manual time cannot move backwards.");
        lock (_gate) _utcNow = _utcNow.Add(amount);
        FireDueTimers();
    }

    public override ITimer CreateTimer(TimerCallback callback, object state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentNullException.ThrowIfNull(callback);
        var timer = new ManualTimer(this, callback, state, dueTime, period);
        lock (_gate) _timers.Add(timer);
        return timer;
    }

    private void FireDueTimers()
    {
        List<(TimerCallback Callback, object State)> callbacks = [];
        lock (_gate)
        {
            foreach (var timer in _timers.ToArray())
                timer.CollectDueCallbacks(_utcNow, callbacks);
        }
        foreach (var callback in callbacks) callback.Callback(callback.State);
    }

    private void Remove(ManualTimer timer)
    {
        lock (_gate) _timers.Remove(timer);
    }

    private sealed class ManualTimer : ITimer
    {
        private readonly MuleSchedulingManualTimeProvider _owner;
        private readonly TimerCallback _callback;
        private readonly object _state;
        private DateTimeOffset? _dueOnUtc;
        private TimeSpan _period;
        private bool _disposed;

        public ManualTimer(
            MuleSchedulingManualTimeProvider owner,
            TimerCallback callback,
            object state,
            TimeSpan dueTime,
            TimeSpan period)
        {
            _owner = owner;
            _callback = callback;
            _state = state;
            Change(dueTime, period);
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (_owner._gate)
            {
                if (_disposed) return false;
                ValidateTimeout(dueTime, nameof(dueTime));
                ValidateTimeout(period, nameof(period));
                _period = period;
                _dueOnUtc = dueTime == Timeout.InfiniteTimeSpan ? null : _owner._utcNow.Add(dueTime);
                return true;
            }
        }

        public void Dispose()
        {
            lock (_owner._gate) _disposed = true;
            _owner.Remove(this);
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }

        public void CollectDueCallbacks(
            DateTimeOffset now,
            ICollection<(TimerCallback Callback, object State)> callbacks)
        {
            if (_dueOnUtc is not { } dueOnUtc) return;
            if (dueOnUtc > now) return;
            callbacks.Add((_callback, _state));
            _dueOnUtc = _period == Timeout.InfiniteTimeSpan
                ? null
                : now.Add(_period);
        }

        private static void ValidateTimeout(TimeSpan value, string parameter)
        {
            if (value < TimeSpan.Zero && value != Timeout.InfiniteTimeSpan)
                throw new ArgumentOutOfRangeException(parameter);
        }
    }
}
