namespace Mule.MultiTenancy;

internal sealed class AsyncLocalMuleTenantContextAccessor : IMuleTenantContextAccessor
{
    private readonly AsyncLocal<ScopeState> _current = new();

    public MuleTenantContext Current => _current.Value?.Context;

    public IDisposable BeginScope(MuleTenantContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var state = new ScopeState(context, _current.Value);
        _current.Value = state;
        return new TenantScope(this, state);
    }

    private sealed record ScopeState(MuleTenantContext Context, ScopeState Parent);

    private sealed class TenantScope : IDisposable
    {
        private AsyncLocalMuleTenantContextAccessor _owner;
        private readonly ScopeState _state;

        public TenantScope(AsyncLocalMuleTenantContextAccessor owner, ScopeState state)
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
