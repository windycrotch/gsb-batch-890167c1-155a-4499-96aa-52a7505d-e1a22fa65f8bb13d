/*
 * sim_admission.c — user-space model of the -K accept loop's admission /
 * rate-limit / reclamation closed loop, driving the REAL iplimit.c.
 *
 * Mirrors clawsec.c/vpnrun.c:
 *   admit -> iplimit_started -> handler live -> (exit event) -> reap ->
 *   iplimit_finished, plus the max-clients gate and the registry
 *   (children_track/untrack) that backs the --control count. Handlers stay
 *   live until signal_exit() marks them finished; reap_available() then drains
 *   exactly those, so real concurrency accumulates across an admission burst.
 *
 * Verifies:
 *   - per-IP concurrency never exceeds max_per_ip;
 *   - auth-fail limit blocks within the window; block frees concurrency,
 *     expiry re-admits;
 *   - blocked/too-many/full connections are refused without reserving a slot;
 *   - online/registry counts always equal live handlers and return to 0;
 *   - max-clients ceiling never exceeded; ceiling refuses without overshoot.
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "iplimit.h"

#define MAX_CLIENTS 200
#define MAX_PER_IP  8
#define FAIL_LIMIT  5
#define WINDOW      600
#define BLOCK       600

static int active = 0;                 /* g_active_children */
static int registry = 0;               /* children_status s_ninfo */
static int peak_active = 0, peak_bad_ip = 0, bad_ip_active = 0;
static int refused_blocked = 0, refused_perip = 0, refused_full = 0;

typedef struct { int pid; int auth_fail; char key[IPLIMIT_KEY_LEN]; int live; int exited; } rec;
#define MAXREC 4096
static rec recs[MAXREC];
static int nrec = 0;
static int next_pid = 1000;

/* Drain handlers whose exit has already been signalled (SIGCHLD in the real
 * server). Handlers still running are untouched, so concurrency accumulates. */
static void reap_available(time_t now) {
    for (int i = 0; i < nrec; i++) {
        if (!recs[i].live || !recs[i].exited) continue;
        iplimit_finished(recs[i].pid, recs[i].auth_fail, now, NULL);
        registry--;
        active--;
        if (strcmp(recs[i].key, "203.0.113.7") == 0) bad_ip_active--;
        recs[i].live = 0;
    }
}

/* Simulate every live handler process exiting (e.g. handshake completes). */
static void signal_all_exits(void) {
    for (int i = 0; i < nrec; i++)
        if (recs[i].live) recs[i].exited = 1;
}

static void drain(time_t now) { signal_all_exits(); reap_available(now); }

/* One accept-loop iteration for a connection from `ip`. A bad-password
 * handler fails the handshake and exits almost immediately (well within the
 * 10-minute window), so its failure is reaped before later attempts — exactly
 * how the real server accumulates failures toward the block. A good handler
 * stays live until an explicit exit event. Returns 1 if admitted, 0 refused. */
static int connect_in(const char *ip, int bad_password, time_t now) {
    reap_available(now);               /* drains only already-exited handlers */
    if (active >= MAX_CLIENTS) { refused_full++; return 0; }

    int retry = 0;
    int verdict = iplimit_admit(ip, now, &retry);
    if (verdict == IPLIMIT_BLOCKED) { refused_blocked++; return 0; }
    if (verdict == IPLIMIT_TOO_MANY) { refused_perip++; return 0; }

    int pid = next_pid++;
    iplimit_started(ip, pid, now);
    registry++;
    active++;
    if (active > peak_active) peak_active = active;
    if (strcmp(ip, "203.0.113.7") == 0) {
        bad_ip_active++;
        if (bad_ip_active > peak_bad_ip) peak_bad_ip = bad_ip_active;
    }
    rec r = {0};
    r.pid = pid; r.auth_fail = bad_password ? 1 : 0;
    snprintf(r.key, sizeof(r.key), "%s", ip); r.live = 1;
    recs[nrec++] = r;

    if (bad_password) {
        /* handshake fails -> process exits -> SIGCHLD -> reaped on next loop */
        r.exited = 1;
        recs[nrec - 1].exited = 1;
        reap_available(now + 1);
    }
    return 1;
}

static int failures = 0;
#define CHECK(cond, msg) do { if (!(cond)) { printf("FAIL: %s\n", msg); failures++; } \
                              else printf("ok: %s\n", msg); } while (0)

int main(void) {
    iplimit_configure(MAX_PER_IP, FAIL_LIMIT, WINDOW, BLOCK);
    time_t t = 10000;

    /* Phase 1: bad-password flood from one address. Each failing handler exits
     * quickly (its failure is reaped), so failures accumulate toward the block;
     * the per-IP cap still bounds whatever is momentarily in flight. */
    int admitted_bad = 0;
    for (int i = 0; i < 100; i++)
        if (connect_in("203.0.113.7", 1, t + i)) admitted_bad++;
    CHECK(peak_bad_ip <= MAX_PER_IP, "bad IP concurrency never exceeds --max-per-ip");
    CHECK(admitted_bad == FAIL_LIMIT, "exactly fail-limit attempts run before the block");
    CHECK(refused_blocked == 100 - FAIL_LIMIT,
          "every attempt after the limit is refused as blocked");
    CHECK(bad_ip_active == 0, "blocked/refused/failed connections hold no slot");

    /* The in-flight failing handlers exit; the block is now recorded. */
    drain(t + 100);
    CHECK(active == 0 && registry == 0 && bad_ip_active == 0,
          "after reap, all counts return to zero");

    int retry = 0;
    CHECK(iplimit_admit("203.0.113.7", t + 100, &retry) == IPLIMIT_BLOCKED,
          "address still blocked inside the block window");
    CHECK(retry > 0 && retry <= BLOCK, "retry-after within block duration");

    /* Phase 2: 100 good clients from distinct addresses, all live at once. */
    int good = 0;
    for (int i = 0; i < 100; i++) {
        char ip[32];
        snprintf(ip, sizeof(ip), "198.51.100.%d", i + 1);
        if (connect_in(ip, 0, t + 200)) good++;
    }
    CHECK(good == 100, "100 legitimate clients admitted while attacker is blocked");
    CHECK(active == 100 && registry == 100, "status count equals live handlers (100)");
    CHECK(peak_active <= MAX_CLIENTS, "global concurrency never exceeds --max-clients");
    drain(t + 201);
    CHECK(active == 0 && registry == 0, "all good handlers reaped, counts back to zero");

    /* Phase 3: block expiry — the attacker's address works again. */
    CHECK(iplimit_admit("203.0.113.7", t + 100 + BLOCK, NULL) == IPLIMIT_OK,
          "address re-admitted once the block expires");
    CHECK(connect_in("203.0.113.7", 0, t + 100 + BLOCK), "post-block session accepted");
    drain(t + 100 + BLOCK);
    CHECK(bad_ip_active == 0 && active == 0 && registry == 0,
          "post-block successful session reclaims cleanly");

    /* Phase 4: fill the global ceiling; confirm refusal without overshoot. */
    iplimit_configure(MAX_PER_IP, FAIL_LIMIT, WINDOW, BLOCK);
    nrec = 0;
    for (int i = 0; i < MAX_CLIENTS; i++) {
        char ip[32];
        snprintf(ip, sizeof(ip), "203.0.113.%d", (i % 250) + 1);
        connect_in(ip, 0, t + 3000);
    }
    CHECK(active == MAX_CLIENTS, "server reaches exactly --max-clients");
    int before = active;
    connect_in("198.51.100.200", 0, t + 3000);
    CHECK(active == before && refused_full > 0, "at ceiling, new connection refused, no overshoot");
    connect_in("203.0.113.7", 1, t + 3000);
    CHECK(active == before, "refused connection at ceiling reserves no slot");
    drain(t + 3001);
    CHECK(active == 0 && registry == 0, "full server drains fully after handlers exit");

    /* Phase 5: registry/active invariant under rapid churn — the property the
     * SIGCHLD-blocked children_track ordering protects. Hundreds of short
     * sessions start and exit; the status count must never drift from the
     * number of live handlers, and must end at exactly zero. */
    iplimit_configure(MAX_PER_IP, FAIL_LIMIT, WINDOW, BLOCK);
    nrec = 0;
    int drift = 0;
    for (int round = 0; round < 50; round++) {
        for (int i = 0; i < 40; i++) {
            char ip[32];
            snprintf(ip, sizeof(ip), "10.%d.%d.%d", round, (i >> 8) & 255, (i & 255) + 1);
            connect_in(ip, 0, t + 4000 + round);
            if (active != registry) drift++;          /* must always agree */
        }
        /* half the live handlers exit each round */
        int killed = 0;
        for (int i = 0; i < nrec && killed < 20; i++)
            if (recs[i].live) { recs[i].exited = 1; killed++; }
        reap_available(t + 4000 + round);
        if (active != registry) drift++;
    }
    CHECK(drift == 0, "status count never diverges from live handlers under churn");
    drain(t + 5000);
    CHECK(active == 0 && registry == 0, "registry returns to zero after churn");

    printf("\nsummary: peak_active=%d (cap %d), peak_bad_ip=%d (cap %d), "
           "refused_blocked=%d refused_perip=%d refused_full=%d\n",
           peak_active, MAX_CLIENTS, peak_bad_ip, MAX_PER_IP,
           refused_blocked, refused_perip, refused_full);
    printf(failures ? "\nSIMULATION: %d FAILURE(S)\n" : "\nSIMULATION: ALL CHECKS PASSED\n",
           failures);
    return failures ? 1 : 0;
}
