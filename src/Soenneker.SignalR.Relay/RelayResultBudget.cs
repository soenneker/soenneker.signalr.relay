namespace Soenneker.SignalR.Relay;

// Reserve the maximum reply before dispatch so a full cache never compromises retry safety.
internal sealed class RelayResultBudget(int capacity = 4096)
{
    public const int MaxResultBytes = 16 * 1024;
    private int _available = capacity;

    public bool TryReserve()
    {
        if (Interlocked.Decrement(ref _available) >= 0) return true;
        Release();
        return false;
    }

    public void Release() => Interlocked.Increment(ref _available);
}
