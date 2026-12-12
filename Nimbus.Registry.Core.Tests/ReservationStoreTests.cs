using Nimbus.Registry.Services;
using Nimbus.Shared.Models;
using Xunit;

namespace Nimbus.Registry.Core.Tests;

public class ReservationStoreTests
{
    private readonly FakeClock clock = new();
    private ReservationStore NewStore() => new(clock);
    private long Now => clock.NowUnix;

    private TransferReservation Make(string id = "res-1", string uid = "uid-1",
        string target = "backend-1", long? expiresAt = null) => new()
    {
        Id = id,
        PlayerUid = uid,
        PlayerName = "tester",
        SourceServerId = "hub",
        TargetServerId = target,
        ExpiresAtUnix = expiresAt ?? Now + 60,
    };

    [Fact]
    public void Consume_IsSingleUse()
    {
        var store = NewStore();
        store.Add(Make());

        Assert.NotNull(store.Consume("res-1", "backend-1"));
        Assert.Null(store.Consume("res-1", "backend-1"));
    }

    [Fact]
    public void Consume_WrongTarget_ReturnsNull_AndKeepsTheReservation()
    {
        var store = NewStore();
        store.Add(Make());

        Assert.Null(store.Consume("res-1", "other-backend"));
        // A mismatched target must not burn the reservation for the legitimate backend.
        Assert.NotNull(store.Peek("res-1"));
        Assert.NotNull(store.Consume("res-1", "BACKEND-1")); // target match is case-insensitive
    }

    [Fact]
    public void Consume_Expired_ReturnsNull_AndRemoves()
    {
        var store = NewStore();
        store.Add(Make(expiresAt: Now + 60));
        clock.Advance(TimeSpan.FromSeconds(61)); // outlive the TTL for real

        Assert.Null(store.Consume("res-1", "backend-1"));
        Assert.Null(store.Peek("res-1"));
    }

    [Fact]
    public void ConsumeByUid_MatchesUidAndTarget_SingleUse()
    {
        var store = NewStore();
        store.Add(Make());

        Assert.Null(store.ConsumeByUid("uid-1", "other-backend"));
        Assert.Null(store.ConsumeByUid("other-uid", "backend-1"));

        var taken = store.ConsumeByUid("UID-1", "backend-1"); // uid match is case-insensitive
        Assert.NotNull(taken);
        Assert.Equal("res-1", taken!.Id);
        Assert.Null(store.ConsumeByUid("uid-1", "backend-1"));
    }

    [Fact]
    public void ConsumeByUid_SkipsExpired_TakesValid()
    {
        var store = NewStore();
        store.Add(Make(id: "res-old", expiresAt: Now + 30));
        store.Add(Make(id: "res-new", expiresAt: Now + 300));
        clock.Advance(TimeSpan.FromSeconds(31)); // res-old ages out, res-new survives

        var taken = store.ConsumeByUid("uid-1", "backend-1");

        Assert.NotNull(taken);
        Assert.Equal("res-new", taken!.Id);
    }

    [Fact]
    public void Prune_DropsOnlyExpired()
    {
        var store = NewStore();
        store.Add(Make(id: "res-old", expiresAt: Now + 30));
        store.Add(Make(id: "res-new", expiresAt: Now + 300));
        clock.Advance(TimeSpan.FromSeconds(31));

        Assert.Equal(1, store.Prune());
        Assert.Null(store.Peek("res-old"));
        Assert.NotNull(store.Peek("res-new"));
    }

    [Fact]
    public void GetOrAdd_SameKeyWhileLive_ReturnsTheExistingTicketAndDoesNotAddAnother()
    {
        var store = NewStore();
        var first = Make(id: "res-1");
        var secondCandidate = Make(id: "res-2");

        var (got1, reused1) = store.GetOrAdd(first);
        var (got2, reused2) = store.GetOrAdd(secondCandidate);

        Assert.Equal("res-1", got1.Id);
        Assert.False(reused1);
        Assert.Equal("res-1", got2.Id);
        Assert.True(reused2);
        Assert.Null(store.Peek("res-2"));
        Assert.Single(store.Active());
    }

    [Fact]
    public void GetOrAdd_DifferentKeys_KeepsBothTickets()
    {
        var store = NewStore();

        var (a, _) = store.GetOrAdd(Make(id: "res-a", uid: "uid-1"));
        var (b, _) = store.GetOrAdd(Make(id: "res-b", uid: "uid-2"));
        var (c, _) = store.GetOrAdd(Make(id: "res-c", target: "backend-2"));

        Assert.Equal("res-a", a.Id);
        Assert.Equal("res-b", b.Id);
        Assert.Equal("res-c", c.Id);
        Assert.Equal(3, store.Active().Count);
    }

    [Fact]
    public async Task GetOrAdd_ConcurrentSameKey_ProducesExactlyOneConsumableTicket()
    {
        var store = NewStore();
        const int concurrency = 128;

        var tickets = await Task.WhenAll(Enumerable.Range(0, concurrency).Select(i =>
            Task.Run(() => store.GetOrAdd(Make(id: $"candidate-{i}")))));

        // Every caller gets the one winning ticket, whichever candidate won the per-key gate.
        var winnerId = tickets[0].Reservation.Id;
        Assert.All(tickets, t => Assert.Equal(winnerId, t.Reservation.Id));
        Assert.Contains(winnerId, Enumerable.Range(0, concurrency).Select(i => $"candidate-{i}"));
        Assert.Equal(1, tickets.Count(t => !t.Reused));
        Assert.Single(store.Active());
        Assert.NotNull(store.Peek(winnerId));

        // The losing candidates were never stored under their own ids.
        foreach (var id in Enumerable.Range(0, concurrency).Select(i => $"candidate-{i}").Where(id => id != winnerId))
            Assert.Null(store.Peek(id));

        Assert.NotNull(store.ConsumeByUid("uid-1", "backend-1"));
        Assert.Null(store.ConsumeByUid("uid-1", "backend-1"));
    }

    [Fact]
    public void GetOrAdd_AfterConsumeOrExpiry_AllowsAFreshTicket()
    {
        var store = NewStore();

        var (first, _) = store.GetOrAdd(Make(id: "res-1"));
        Assert.NotNull(store.Consume(first.Id, "backend-1"));

        var (afterConsume, reusedAfterConsume) = store.GetOrAdd(Make(id: "res-2"));
        Assert.Equal("res-2", afterConsume.Id);
        Assert.False(reusedAfterConsume);

        clock.Advance(TimeSpan.FromSeconds(61));
        var (afterExpiry, reusedAfterExpiry) = store.GetOrAdd(Make(id: "res-3", expiresAt: Now + 300));
        Assert.Equal("res-3", afterExpiry.Id);
        Assert.False(reusedAfterExpiry);
        Assert.Null(store.Peek("res-2"));
    }

    [Fact]
    public void PersistedTickets_RestoreAcrossRestart_AndDedupStillHolds()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nimbus-res-store-" + Guid.NewGuid().ToString("N"));
        try
        {
            var stateFile = RegistryStateFiles.Reservations(dir);
            var clock1 = new FakeClock();
            var store1 = new ReservationStore(clock1, stateFile);

            var (ticket, reused) = store1.GetOrAdd(new TransferReservation
            {
                Id = "persisted-1",
                PlayerUid = "uid-1",
                PlayerName = "alice",
                SourceServerId = "hub",
                TargetServerId = "backend-1",
                ExpiresAtUnix = clock1.NowUnix + 300,
            });
            Assert.False(reused);
            Assert.Equal("persisted-1", ticket.Id);

            // An expired ticket in the file must not be restored as a live dedup hit.
            store1.Add(new TransferReservation
            {
                Id = "persisted-old",
                PlayerUid = "uid-old",
                TargetServerId = "backend-1",
                ExpiresAtUnix = clock1.NowUnix - 1,
            });

            // Simulate a proxy/registry restart: a brand-new store over the same state file
            // and the same clock timeline.
            var clock2 = new FakeClock();
            var store2 = new ReservationStore(clock2, RegistryStateFiles.Reservations(dir));

            var restored = Assert.Single(store2.Active());
            Assert.Equal("persisted-1", restored.Id);

            // The dedup rule survives restart: the same key returns the restored ticket.
            var (again, reusedAgain) = store2.GetOrAdd(new TransferReservation
            {
                Id = "new-candidate",
                PlayerUid = "uid-1",
                TargetServerId = "backend-1",
                ExpiresAtUnix = clock2.NowUnix + 300,
            });
            Assert.Equal("persisted-1", again.Id);
            Assert.True(reusedAgain);
            Assert.Null(store2.Peek("new-candidate"));

            // And the restored ticket is still consumable by the landing path.
            Assert.NotNull(store2.ConsumeByUid("uid-1", "backend-1"));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
        }
    }
}
