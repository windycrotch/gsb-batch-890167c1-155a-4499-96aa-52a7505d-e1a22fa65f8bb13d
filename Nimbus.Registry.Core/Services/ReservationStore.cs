using System.Collections.Concurrent;
using Nimbus.Shared.Models;

namespace Nimbus.Registry.Services;

// Short-lived single-use transfer reservations. Consumed (removed) on the first successful
// validation by a backend. Background sweep drops expired entries.
//
// Beyond id-keyed tickets this store keeps a dedup index on (PlayerUid, TargetServerId):
// while a ticket for that pair is still live (present and unexpired), every mint for the same
// pair returns the SAME ticket instead of stacking a second one. The index is what makes
// concurrent mints for one player/target converge on exactly one consumable ticket.
public sealed class ReservationStore
{
    private readonly ConcurrentDictionary<string, TransferReservation> _reservations = new();

    // Dedup key (see Key) -> the reservation id currently standing for that player/target.
    private readonly ConcurrentDictionary<string, string> _byKey = new(StringComparer.Ordinal);

    // One per dedup key, so the check-then-insert slow path for a hot key is serialized without
    // putting a global lock on mints for unrelated players.
    private readonly ConcurrentDictionary<string, object> _keyGates = new();

    private readonly TimeProvider _clock;
    private readonly RegistryStateFile<TransferReservation>? _state;

    public ReservationStore(TimeProvider? clock = null, RegistryStateFile<TransferReservation>? state = null)
    {
        _clock = clock ?? TimeProvider.System;
        _state = state;
        if (_state is null) return;

        // Restore only tickets that are still inside their validity window. A ticket that
        // expired while the registry was down is dead and must not come back as a dedup hit.
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        foreach (var r in _state.Load())
        {
            if (r is null || string.IsNullOrEmpty(r.Id) ||
                string.IsNullOrEmpty(r.PlayerUid) || string.IsNullOrEmpty(r.TargetServerId))
                continue;
            if (now > r.ExpiresAtUnix) continue;
            _reservations[r.Id] = r;
            _byKey[Key(r.PlayerUid, r.TargetServerId)] = r.Id;
        }
    }

    // The dedup identity. The NUL separator cannot occur in a uid or a server id, and both
    // sides are lower-cased so "Uid-1"/"CREATIVE" collide the way the consume lookups do.
    public static string Key(string playerUid, string targetServerId)
        => (playerUid ?? "").ToLowerInvariant() + "\u0000" + (targetServerId ?? "").ToLowerInvariant();

    public void Add(TransferReservation r)
    {
        _reservations[r.Id] = r;
        _byKey[Key(r.PlayerUid, r.TargetServerId)] = r.Id;
        Persist();
    }

    // Returns the live ticket already standing for (candidate.PlayerUid, candidate.TargetServerId)
    // when one exists, otherwise stores candidate and returns it. The Reused flag says which
    // happened: true means the caller got a ticket an earlier mint created.
    //
    // Atomic under concurrency: the fast path is lock-free; the slow path takes the per-key
    // gate and re-checks, so N concurrent mints for one key can never store two tickets.
    public (TransferReservation Reservation, bool Reused) GetOrAdd(TransferReservation candidate)
    {
        string key = Key(candidate.PlayerUid, candidate.TargetServerId);

        if (TryGetLiveByKey(key, out var existing))
            return (existing!, true);

        var gate = _keyGates.GetOrAdd(key, _ => new object());
        lock (gate)
        {
            if (TryGetLiveByKey(key, out var existing2))
                return (existing2!, true);

            // The pointer may name an expired ticket the sweep has not collected yet. Drop it
            // from the id map so the new ticket is the only live row for this key.
            if (_byKey.TryGetValue(key, out var staleId) &&
                _reservations.TryGetValue(staleId, out var stale) &&
                _clock.GetUtcNow().ToUnixTimeSeconds() > stale.ExpiresAtUnix)
            {
                _reservations.TryRemove(staleId, out _);
            }

            _reservations[candidate.Id] = candidate;
            _byKey[key] = candidate.Id;
            Persist();
            return (candidate, false);
        }
    }

    private bool TryGetLiveByKey(string key, out TransferReservation? reservation)
    {
        reservation = null;
        if (!_byKey.TryGetValue(key, out var id)) return false;
        if (!_reservations.TryGetValue(id, out var r))
        {
            // The ticket was consumed and its key index cleaned by Consume; this is the
            // defensive cleanup for any removal path that missed the index.
            _byKey.TryRemove(key, out _);
            return false;
        }
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        if (now > r.ExpiresAtUnix) return false;
        reservation = r;
        return true;
    }

    // Validate and consume a reservation. Returns it if it exists, isn't expired, and matches
    // the requested target server. Removed atomically on success.
    public TransferReservation? Consume(string id, string targetServerId)
    {
        if (!_reservations.TryGetValue(id, out var r)) return null;
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        if (now > r.ExpiresAtUnix)
        {
            _reservations.TryRemove(id, out _);
            RemoveKeyIndexIfPointsHere(Key(r.PlayerUid, r.TargetServerId), id);
            Persist();
            return null;
        }
        if (!string.Equals(r.TargetServerId, targetServerId, StringComparison.OrdinalIgnoreCase)) return null;
        if (_reservations.TryRemove(id, out var taken))
        {
            RemoveKeyIndexIfPointsHere(Key(taken.PlayerUid, taken.TargetServerId), id);
            Persist();
            return taken;
        }
        return null;
    }

    public TransferReservation? Peek(string id)
        => _reservations.TryGetValue(id, out var r) ? r : null;

    // Consume any non-expired reservation that matches (PlayerUid, TargetServerId). Used by
    // the target backend during identification when the player arrives without an explicit
    // reservation id (vanilla clients have no way to carry one).
    public TransferReservation? ConsumeByUid(string playerUid, string targetServerId)
    {
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        foreach (var kv in _reservations)
        {
            var r = kv.Value;
            if (now > r.ExpiresAtUnix) continue;
            if (!string.Equals(r.PlayerUid, playerUid, StringComparison.OrdinalIgnoreCase)) continue;
            if (!string.Equals(r.TargetServerId, targetServerId, StringComparison.OrdinalIgnoreCase)) continue;
            if (_reservations.TryRemove(kv.Key, out var taken))
            {
                RemoveKeyIndexIfPointsHere(Key(taken.PlayerUid, taken.TargetServerId), kv.Key);
                Persist();
                return taken;
            }
        }
        return null;
    }

    public int Prune()
    {
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        int dropped = 0;
        foreach (var kv in _reservations)
        {
            if (now <= kv.Value.ExpiresAtUnix) continue;
            if (_reservations.TryRemove(kv.Key, out _))
            {
                dropped++;
                RemoveKeyIndexIfPointsHere(Key(kv.Value.PlayerUid, kv.Value.TargetServerId), kv.Key);
            }
        }
        if (dropped > 0) Persist();
        return dropped;
    }

    // Every currently-valid ticket. Used by persistence and by budget checks that count the
    // registry's live tickets after a deduped burst.
    public IReadOnlyList<TransferReservation> Active()
    {
        long now = _clock.GetUtcNow().ToUnixTimeSeconds();
        var list = new List<TransferReservation>(_reservations.Count);
        foreach (var kv in _reservations)
            if (now <= kv.Value.ExpiresAtUnix) list.Add(kv.Value);
        return list;
    }

    private void RemoveKeyIndexIfPointsHere(string key, string reservationId)
    {
        if (_byKey.TryGetValue(key, out var pointed) && string.Equals(pointed, reservationId, StringComparison.Ordinal))
            _byKey.TryRemove(key, out _);
    }

    private void Persist()
        => _state?.Save(Active(), _clock.GetUtcNow().ToUnixTimeSeconds());
}
