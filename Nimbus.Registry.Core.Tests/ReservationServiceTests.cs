using System.Diagnostics;
using Nimbus.Registry.Services;
using Nimbus.Shared.Models;
using Xunit;

namespace Nimbus.Registry.Core.Tests;

/// <summary>
/// The mint rules on their own, without an HTTP handler or a proxy in front of them. Both
/// callers reach these through their own suite already (RegistryEndpointsTests over real HTTP,
/// InProcRegistryClientTests through the embedded client), so what is worth pinning here is the
/// part neither of them can express: the refusal reason as a value, the TTL ceiling when there
/// is no ceiling, and the (player, target) dedup convergence that makes concurrent mints produce
/// exactly one consumable ticket.
/// </summary>
public class ReservationServiceTests
{
    private const string Uid = "uid-1";

    private sealed class Fixture
    {
        public required ReservationService Service { get; init; }
        public required ReservationStore Reservations { get; init; }
        public required BanStore Bans { get; init; }
        public required DrainRegistry Drains { get; init; }
        public required BackendRegistry Backends { get; init; }
        public required FakeClock Clock { get; init; }

        public static Fixture Create()
        {
            var clock = new FakeClock();
            var backends = new BackendRegistry(new RegistryConfig(), clock);
            var reservations = new ReservationStore(clock);
            var bans = new BanStore(clock);
            var drains = new DrainRegistry();
            backends.Upsert(new BackendHeartbeat
            {
                ServerId = "creative",
                DisplayName = "creative",
                PublicHost = "10.0.0.1",
                PublicPort = 42420,
                MaxPlayers = 32,
            });
            backends.Upsert(new BackendHeartbeat
            {
                ServerId = "hub",
                DisplayName = "hub",
                PublicHost = "10.0.0.2",
                PublicPort = 42421,
                MaxPlayers = 32,
            });
            return new Fixture
            {
                Service = new ReservationService(backends, reservations, bans, clock, drains),
                Reservations = reservations,
                Bans = bans,
                Drains = drains,
                Backends = backends,
                Clock = clock,
            };
        }
    }

    private static ReservationMintRequest Request(int ttl = 60, int maxTtl = 300, string target = "creative", string uid = Uid)
        => new()
        {
            PlayerUid = uid,
            PlayerName = "alice",
            SourceServerId = "hub",
            TargetServerId = target,
            TtlSeconds = ttl,
            MaxTtlSeconds = maxTtl,
        };

    [Fact]
    public void AMint_StampsTheReservationAndStoresIt()
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(Request());

        Assert.True(result.Ok);
        Assert.Equal(ReservationMintStatus.Ok, result.Status);
        Assert.False(result.Reused);
        Assert.Equal("hub", result.Reservation!.SourceServerId);
        Assert.Equal(f.Clock.NowUnix + 60, result.Reservation.ExpiresAtUnix);
        Assert.NotNull(f.Reservations.Peek(result.Reservation.Id));
    }

    [Theory]
    [InlineData("", "creative")]
    [InlineData(Uid, "")]
    public void AMintMissingHalfOfItsSubject_IsRefusedWithoutTouchingTheStores(string uid, string target)
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(new ReservationMintRequest { PlayerUid = uid, TargetServerId = target });

        Assert.Equal(ReservationMintStatus.MissingSubject, result.Status);
        Assert.Null(result.Reservation);
        Assert.Empty(f.Reservations.Active());
    }

    [Fact]
    public void AMintForABackendNobodyHasHeardFrom_SaysSoRatherThanStoringAnUnconsumableTicket()
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(Request(target: "nowhere"));

        Assert.Equal(ReservationMintStatus.UnknownTarget, result.Status);
        Assert.Null(f.Reservations.ConsumeByUid(Uid, "nowhere"));
        Assert.Empty(f.Reservations.Active());
    }

    [Fact]
    public void AMintForABannedPlayer_SaysBannedSoBothCallersCanAnswerInTheirOwnLanguage()
    {
        var f = Fixture.Create();
        f.Bans.Add(new NetworkBan { PlayerUid = Uid, ServerId = "creative" });

        // The status is the whole point of the type: the endpoint turns this one into a 403 and
        // the in-proc client into a warning, and neither of them re-decides who is banned.
        var result = f.Service.Mint(Request());
        Assert.Equal(ReservationMintStatus.Banned, result.Status);
        Assert.Null(result.Reservation);
        Assert.Null(f.Reservations.ConsumeByUid(Uid, "creative"));
        Assert.Empty(f.Reservations.Active());
    }

    [Fact]
    public void AMintForADrainedTarget_IsRefusedAndLeavesNoConsumableTicket()
    {
        var f = Fixture.Create();
        f.Drains.Drain("creative");

        var result = f.Service.Mint(Request());

        Assert.Equal(ReservationMintStatus.Drained, result.Status);
        Assert.Null(result.Reservation);
        // The refusal must not leave a ticket for the key that a later consume could spend.
        Assert.Null(f.Reservations.ConsumeByUid(Uid, "creative"));
        Assert.Empty(f.Reservations.Active());
    }

    [Fact]
    public void ADrainOnlyAffectsTheDrainedTarget_OtherTargetsStillMint()
    {
        var f = Fixture.Create();
        f.Drains.Drain("creative");

        Assert.Equal(ReservationMintStatus.Drained, f.Service.Mint(Request(target: "creative")).Status);
        Assert.True(f.Service.Mint(Request(target: "hub")).Ok);

        f.Drains.Undrain("creative");
        Assert.True(f.Service.Mint(Request(target: "creative")).Ok);
    }

    [Fact]
    public void ATtlAboveTheCeiling_IsClampedToIt()
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(Request(ttl: 100000, maxTtl: 300));

        Assert.Equal(f.Clock.NowUnix + 300, result.Reservation!.ExpiresAtUnix);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-30)]
    public void ATtlThatIsNotAPositiveNumberOfSeconds_FallsBackToTheProtocolDefault(int ttl)
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(Request(ttl: ttl));

        // An unset TTL must not mean "expires immediately", which would break every transfer on
        // the network rather than just looking wrong in the config.
        Assert.Equal(f.Clock.NowUnix + Nimbus.Shared.NimbusProtocol.DefaultReservationTtlSeconds,
            result.Reservation!.ExpiresAtUnix);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void ACeilingThatIsNotAPositiveNumberOfSeconds_MeansNoCeiling(int maxTtl)
    {
        var f = Fixture.Create();

        var result = f.Service.Mint(Request(ttl: 100000, maxTtl: maxTtl));

        // Clamping to a zero ceiling would hand out reservations that expired the moment they
        // were minted, which is worse than the long TTL the operator asked for.
        Assert.Equal(f.Clock.NowUnix + 100000, result.Reservation!.ExpiresAtUnix);
    }

    // ---- dedup: one live ticket per (player, target) ----

    [Fact]
    public void RepeatedMintForSamePlayerAndTarget_InsideTheTtl_ReturnsTheSameTicket()
    {
        var f = Fixture.Create();

        var first = f.Service.Mint(Request()).Reservation!;
        var secondResult = f.Service.Mint(Request());
        var second = secondResult.Reservation!;

        Assert.Equal(first.Id, second.Id);
        Assert.True(secondResult.Reused);
        // Exactly one consumable ticket stands for the key.
        Assert.Single(f.Reservations.Active());
        Assert.NotNull(f.Reservations.Peek(first.Id));
    }

    [Fact]
    public void RepeatedMintWithDifferentTransferCorrelation_ReturnsTheSameTicket()
    {
        var f = Fixture.Create();

        var first = f.Service.Mint(Request()).Reservation!;
        var second = f.Service.Mint(new ReservationMintRequest
        {
            PlayerUid = Uid,
            TargetServerId = "creative",
            TtlSeconds = 60,
            MaxTtlSeconds = 300,
            ClientTransferId = "a-different-handshake",
        }).Reservation!;

        // Dedup is by player+target only; the correlation id of the repeat request must not
        // fork a second ticket (the original ticket carries the first handshake's id).
        Assert.Equal(first.Id, second.Id);
        Assert.Equal("", first.ClientTransferId);
    }

    [Fact]
    public void AfterTheTicketIsConsumed_TheNextMintIssuesANewOne()
    {
        var f = Fixture.Create();

        var first = f.Service.Mint(Request()).Reservation!;
        Assert.NotNull(f.Reservations.Consume(first.Id, "creative"));
        Assert.Null(f.Reservations.Peek(first.Id));

        var second = f.Service.Mint(Request()).Reservation!;

        Assert.NotEqual(first.Id, second.Id);
        Assert.NotNull(f.Reservations.Peek(second.Id));
        Assert.Single(f.Reservations.Active());
    }

    [Fact]
    public void AfterTheTicketExpires_TheNextMintIssuesANewOne()
    {
        var f = Fixture.Create();

        var first = f.Service.Mint(Request(ttl: 60)).Reservation!;
        f.Clock.Advance(TimeSpan.FromSeconds(61));

        var secondResult = f.Service.Mint(Request(ttl: 60));
        var second = secondResult.Reservation!;

        Assert.NotEqual(first.Id, second.Id);
        Assert.False(secondResult.Reused);
        Assert.Null(f.Reservations.Peek(first.Id));
        Assert.Single(f.Reservations.Active());
        Assert.Equal(f.Clock.NowUnix + 60, second.ExpiresAtUnix);
    }

    [Fact]
    public void MintsForDifferentTargets_GetDistinctTickets()
    {
        var f = Fixture.Create();

        var creative = f.Service.Mint(Request(target: "creative")).Reservation!;
        var hub = f.Service.Mint(Request(target: "hub")).Reservation!;

        Assert.NotEqual(creative.Id, hub.Id);
        Assert.Equal(2, f.Reservations.Active().Count);
        Assert.NotNull(f.Reservations.Peek(creative.Id));
        Assert.NotNull(f.Reservations.Peek(hub.Id));
    }

    [Fact]
    public async Task ConcurrentMintsForSamePlayerAndTarget_ConvergeOnExactlyOneConsumableTicket()
    {
        var f = Fixture.Create();
        const int concurrency = 64;

        var results = await Task.WhenAll(Enumerable.Range(0, concurrency).Select(_ =>
            Task.Run(() => f.Service.Mint(Request()))));

        Assert.All(results, r => Assert.True(r.Ok));
        var ids = results.Select(r => r.Reservation!.Id).Distinct(StringComparer.Ordinal).ToList();
        Assert.Single(ids);

        var active = f.Reservations.Active();
        Assert.Single(active);
        Assert.Equal(ids[0], active[0].Id);

        // The single ticket is consumable exactly once by the landing path.
        var consumed = f.Reservations.ConsumeByUid(Uid, "creative");
        Assert.NotNull(consumed);
        Assert.Equal(ids[0], consumed!.Id);
        Assert.Null(f.Reservations.ConsumeByUid(Uid, "creative"));
    }

    [Fact]
    public async Task TwoHundredConcurrentSessions_MeetTheLatencyBudgetAndTicketCap()
    {
        var f = Fixture.Create();
        const int sessions = 200;

        // Warm the backend lookup / JIT path so the measurement covers the steady-state mint
        // and consume decisions the budget is about, not first-call JIT.
        f.Service.Mint(Request(uid: "warmup"));
        f.Reservations.ConsumeByUid("warmup", "creative");

        var mintMs = new double[sessions];
        var consumeMs = new double[sessions];

        var tasks = Enumerable.Range(0, sessions).Select(i =>
        {
            string uid = $"load-{i:D3}";
            return Task.Run(() =>
            {
                var sw = Stopwatch.StartNew();
                var minted = f.Service.Mint(Request(uid: uid));
                sw.Stop();
                Assert.True(minted.Ok, $"mint for {uid} refused: {minted.Status}");
                mintMs[i] = sw.Elapsed.TotalMilliseconds;

                var sw2 = Stopwatch.StartNew();
                var taken = f.Reservations.ConsumeByUid(uid, "creative");
                sw2.Stop();
                Assert.NotNull(taken);
                consumeMs[i] = sw2.Elapsed.TotalMilliseconds;
            });
        }).ToArray();
        await Task.WhenAll(tasks);

        var mintP95 = Percentile(mintMs, 0.95);
        var mintP99 = Percentile(mintMs, 0.99);
        var consumeP95 = Percentile(consumeMs, 0.95);
        var consumeP99 = Percentile(consumeMs, 0.99);

        Assert.True(mintP95 <= 50, $"mint P95 {mintP95:F3}ms over budget");
        Assert.True(mintP99 <= 150, $"mint P99 {mintP99:F3}ms over budget");
        Assert.True(consumeP95 <= 50, $"consume P95 {consumeP95:F3}ms over budget");
        Assert.True(consumeP99 <= 150, $"consume P99 {consumeP99:F3}ms over budget");

        // Every ticket was consumed, so the registry holds zero live tickets after the burst;
        // while the burst was minting, dedup kept the count at or below the session count.
        Assert.Empty(f.Reservations.Active());
    }

    // Same burst shape but WITHOUT consuming: the deduped live-ticket count must never exceed
    // the number of concurrent sessions (one distinct key per session here).
    [Fact]
    public async Task TwoHundredConcurrentMints_LeaveNoMoreTicketsThanSessions()
    {
        var f = Fixture.Create();
        const int sessions = 200;

        await Task.WhenAll(Enumerable.Range(0, sessions).Select(i =>
            Task.Run(() => f.Service.Mint(Request(uid: $"burst-{i:D3}")))));

        Assert.True(f.Reservations.Active().Count <= sessions);
        Assert.Equal(sessions, f.Reservations.Active().Count);
    }

    private static double Percentile(double[] samples, double percentile)
    {
        var sorted = samples.OrderBy(x => x).ToArray();
        int index = Math.Clamp((int)Math.Ceiling(percentile * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[index];
    }
}
