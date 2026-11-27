namespace Mule.Results;

internal sealed class MuleResultContextAccessor
{
    private readonly AsyncLocal<ExecutionState> _current = new();

    public ExecutionState Current => _current.Value;

    public IDisposable Begin(DurableAction action)
    {
        ArgumentNullException.ThrowIfNull(action);
        var state = new ExecutionState(action, _current.Value);
        _current.Value = state;
        return new Scope(this, state);
    }

    public sealed class ExecutionState
    {
        internal ExecutionState(DurableAction action, ExecutionState parent)
        {
            Action = action;
            Parent = parent;
        }

        public DurableAction Action { get; }
        public MuleActionResult PendingResult { get; set; }
        internal ExecutionState Parent { get; }
    }

    private sealed class Scope : IDisposable
    {
        private MuleResultContextAccessor _owner;
        private readonly ExecutionState _state;

        public Scope(MuleResultContextAccessor owner, ExecutionState state)
        {
            _owner = owner;
            _state = state;
        }

        public void Dispose()
        {
            var owner = Interlocked.Exchange(ref _owner, null);
            if (owner != null && ReferenceEquals(owner._current.Value, _state))
                owner._current.Value = _state.Parent;
        }
    }
}
