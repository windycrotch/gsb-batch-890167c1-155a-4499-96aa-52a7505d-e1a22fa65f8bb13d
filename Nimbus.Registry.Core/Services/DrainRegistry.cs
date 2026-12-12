using System.Collections.Concurrent;

namespace Nimbus.Registry.Services;

// Operator cordon state for backends, held by the registry so every proxy and every mint
// decision in the network sees the same drained set.
//
// Drain is deliberately independent of the heartbeat's Maintenance flag: maintenance is
// something the backend reports about itself (it is being upgraded), while drain is an
// operator action against a backend the registry may still be heartbeating healthily. Both
// mean "do not route new landings here"; drain additionally is what the evacuate sweep acts on.
//
// The set survives a registry/proxy restart through its state file, the same write-through
// pattern BanStore uses. Without a state file the registry is memory-only (tests and the
// registry-disabled paths).
public sealed class DrainRegistry
{
    private readonly ConcurrentDictionary<string, byte> _drained = new(StringComparer.OrdinalIgnoreCase);
    private readonly RegistryStateFile<string>? _state;
    private readonly object saveGate = new();

    public DrainRegistry(RegistryStateFile<string>? state = null)
    {
        _state = state;
        if (_state is null) return;

        foreach (var serverId in _state.Load())
        {
            if (!string.IsNullOrWhiteSpace(serverId))
                _drained[serverId.Trim()] = 0;
        }
    }

    // Adds a backend to the drained set. Returns true when this call changed the set, so the
    // admin answer can tell a fresh drain from a repeated one.
    public bool Drain(string serverId)
    {
        if (string.IsNullOrWhiteSpace(serverId)) return false;
        bool added = _drained.TryAdd(serverId.Trim(), 0);
        if (added) Persist();
        return added;
    }

    public bool Undrain(string serverId)
    {
        if (string.IsNullOrWhiteSpace(serverId)) return false;
        bool removed = _drained.TryRemove(serverId.Trim(), out _);
        if (removed) Persist();
        return removed;
    }

    public bool IsDrained(string? serverId)
        => !string.IsNullOrEmpty(serverId) && _drained.ContainsKey(serverId);

    public IReadOnlyList<string> List()
        => _drained.Keys.OrderBy(x => x, StringComparer.OrdinalIgnoreCase).ToList();

    private void Persist()
    {
        if (_state is null) return;
        lock (saveGate)
            _state.Save(List(), DateTimeOffset.UtcNow.ToUnixTimeSeconds());
    }
}
