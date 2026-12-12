package startup

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/afteracademy/gomicro/auth-service/api/auth/dto"
	userModel "github.com/afteracademy/gomicro/auth-service/api/user/model"
	"github.com/afteracademy/gomicro/auth-service/config"
	"github.com/afteracademy/goserve/v2/network"
	"github.com/google/uuid"
)

// These tests verify the one-time token rotation semantics of session
// renewal. They need the full test infrastructure (Postgres, Redis, NATS and
// RSA keys as configured in ../.test.env); when any of it is missing they
// skip instead of failing.

func testEnvOrSkip(t *testing.T) {
	t.Helper()

	if _, err := os.Stat("../.test.env"); err != nil {
		t.Skip("skipping integration test: ../.test.env not found")
	}

	env := config.NewEnv("../.test.env", false)

	for _, keyPath := range []string{env.RSAPrivateKeyPath, env.RSAPublicKeyPath} {
		if _, err := os.Stat(keyPath); err != nil {
			t.Skipf("skipping integration test: key file %s not found", keyPath)
		}
	}

	targets := map[string]string{
		"postgres": fmt.Sprintf("%s:%d", env.DBHost, env.DBPort),
		"redis":    fmt.Sprintf("%s:%d", env.RedisHost, env.RedisPort),
	}
	if u, err := url.Parse(env.NatsUrl); err == nil && u.Host != "" {
		targets["nats"] = u.Host
	}
	for name, addr := range targets {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Skipf("skipping integration test: %s unreachable at %s", name, addr)
		}
		_ = conn.Close()
	}
}

func setupTestModule(t *testing.T) (Module, Teardown) {
	t.Helper()
	testEnvOrSkip(t)
	_, module, teardown := TestServer()
	return module, teardown
}

func uniqueTestEmail() string {
	return fmt.Sprintf("rotation-%s@example.com", uuid.NewString())
}

func signupRotationUser(t *testing.T, module Module, email string) *dto.UserAuth {
	t.Helper()
	mod := module.GetInstance()

	if _, err := mod.UserService.FetchRoleByCode(userModel.RoleCodeLearner); err != nil {
		if _, err := mod.UserService.CreateRole(userModel.RoleCodeLearner); err != nil {
			t.Fatalf("setup: create learner role: %v", err)
		}
	}

	auth, err := mod.AuthService.SignUpBasic(&dto.SignUpBasic{
		Email:    email,
		Password: "Str0ng!Pass",
		Name:     "Rotation Tester",
	})
	if err != nil {
		t.Fatalf("setup: signup: %v", err)
	}
	return auth
}

func countKeystores(t *testing.T, module Module, userID uuid.UUID) int {
	t.Helper()
	var n int
	err := module.GetInstance().DB.Pool().QueryRow(
		context.Background(),
		"SELECT COUNT(*) FROM keystore WHERE user_id = $1",
		userID,
	).Scan(&n)
	if err != nil {
		t.Fatalf("count keystores: %v", err)
	}
	return n
}

func requireUnauthorized(t *testing.T, err error) {
	t.Helper()
	var apiErr network.ApiError
	if !errors.As(err, &apiErr) || apiErr.GetCode() != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthorized error, got: %v", err)
	}
}

func checkUnauthorized(t *testing.T, err error) {
	t.Helper()
	var apiErr network.ApiError
	if !errors.As(err, &apiErr) || apiErr.GetCode() != http.StatusUnauthorized {
		t.Errorf("expected 401 unauthorized error, got: %v", err)
	}
}

// A successful renewal must invalidate the old session immediately, make the
// new session usable, and any replay of the old refresh token must be
// rejected with 401 without creating extra sessions.
func TestRenewTokenOneTimeRotation(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	t.Cleanup(func() { _, _ = mod.UserService.RemoveUserByEmail(email) })

	auth := signupRotationUser(t, module, email)
	oldAccess := auth.Tokens.AccessToken
	oldRefresh := auth.Tokens.RefreshToken

	if _, _, err := mod.AuthService.Authenticate("Bearer " + oldAccess); err != nil {
		t.Fatalf("access token must authenticate before renewal: %v", err)
	}

	renewed, err := mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: oldRefresh}, oldAccess)
	if err != nil {
		t.Fatalf("first renewal must succeed: %v", err)
	}
	if renewed == nil || renewed.AccessToken == "" || renewed.RefreshToken == "" {
		t.Fatalf("renewal returned empty tokens: %+v", renewed)
	}

	if _, _, err := mod.AuthService.Authenticate("Bearer " + oldAccess); err == nil {
		t.Fatal("old access token must not authenticate after rotation")
	}
	if _, _, err := mod.AuthService.Authenticate("Bearer " + renewed.AccessToken); err != nil {
		t.Fatalf("new access token must authenticate after rotation: %v", err)
	}

	before := countKeystores(t, module, auth.User.ID)
	_, err = mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: oldRefresh}, oldAccess)
	requireUnauthorized(t, err)
	if after := countKeystores(t, module, auth.User.ID); after != before {
		t.Fatalf("replayed refresh token created a session: before=%d after=%d", before, after)
	}
}

// Concurrent renewals of the same token pair: exactly one may succeed, all
// others must get a definitive 401 — never an empty success or a 500.
func TestRenewTokenConcurrentSingleWinner(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	t.Cleanup(func() { _, _ = mod.UserService.RemoveUserByEmail(email) })

	auth := signupRotationUser(t, module, email)
	access := auth.Tokens.AccessToken
	refresh := auth.Tokens.RefreshToken

	const n = 10
	var wg sync.WaitGroup
	tokens := make([]*dto.Tokens, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tokens[i], errs[i] = mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: refresh}, access)
		}(i)
	}
	wg.Wait()

	successes := 0
	for i := 0; i < n; i++ {
		if errs[i] == nil {
			successes++
			if tokens[i] == nil || tokens[i].AccessToken == "" || tokens[i].RefreshToken == "" {
				t.Errorf("renewal #%d succeeded but returned empty tokens", i)
			}
			continue
		}
		if tokens[i] != nil {
			t.Errorf("renewal #%d failed but returned tokens", i)
		}
		checkUnauthorized(t, errs[i])
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 successful renewal out of %d, got %d", n, successes)
	}

	if _, _, err := mod.AuthService.Authenticate("Bearer " + access); err == nil {
		t.Fatal("old access token must not authenticate after concurrent rotation")
	}
	if got := countKeystores(t, module, auth.User.ID); got != 1 {
		t.Fatalf("expected exactly 1 session after concurrent rotation, got %d", got)
	}
}

// Signout racing a renewal must settle into a consistent state: the old pair
// is always unusable afterwards, and if the renewal won, its new session must
// work.
func TestSignOutRenewRaceConsistency(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	password := "Str0ng!Pass"
	t.Cleanup(func() { _, _ = mod.UserService.RemoveUserByEmail(email) })
	signupRotationUser(t, module, email)

	for i := 0; i < 20; i++ {
		auth, err := mod.AuthService.SignInBasic(&dto.SignInBasic{Email: email, Password: password})
		if err != nil {
			t.Fatalf("iteration %d: signin: %v", i, err)
		}
		access := auth.Tokens.AccessToken
		refresh := auth.Tokens.RefreshToken

		_, keystore, err := mod.AuthService.Authenticate("Bearer " + access)
		if err != nil {
			t.Fatalf("iteration %d: authenticate before race: %v", i, err)
		}

		var wg sync.WaitGroup
		var renewed *dto.Tokens
		var renewErr, signoutErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			renewed, renewErr = mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: refresh}, access)
		}()
		go func() {
			defer wg.Done()
			signoutErr = mod.AuthService.SignOut(keystore)
		}()
		wg.Wait()

		if signoutErr != nil {
			t.Fatalf("iteration %d: signout failed: %v", i, signoutErr)
		}

		// The old pair must never authenticate again, regardless of the outcome.
		if _, _, err := mod.AuthService.Authenticate("Bearer " + access); err == nil {
			t.Fatalf("iteration %d: old access token still valid after signout/renew race", i)
		}
		_, replayErr := mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: refresh}, access)
		requireUnauthorized(t, replayErr)

		if renewErr == nil {
			// Renewal won the race: the new session must be usable.
			if renewed == nil || renewed.AccessToken == "" {
				t.Fatalf("iteration %d: renewal succeeded with empty tokens", i)
			}
			if _, _, err := mod.AuthService.Authenticate("Bearer " + renewed.AccessToken); err != nil {
				t.Fatalf("iteration %d: renewed access token not usable: %v", i, err)
			}
		} else {
			// Signout won the race: renewal must be a definitive 401.
			requireUnauthorized(t, renewErr)
		}
	}
}

// A rotated session is invalidated in the database, so a service restart
// (a brand new module with fresh connections and no in-memory state) must
// still reject the old pair and accept the rotated one.
func TestRenewTokenInvalidationSurvivesRestart(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	t.Cleanup(func() { _, _ = mod.UserService.RemoveUserByEmail(email) })

	auth := signupRotationUser(t, module, email)
	oldAccess := auth.Tokens.AccessToken
	oldRefresh := auth.Tokens.RefreshToken

	renewed, err := mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: oldRefresh}, oldAccess)
	if err != nil {
		t.Fatalf("first renewal must succeed: %v", err)
	}

	// Simulate a restart: a completely new server instance over the same DB.
	module2, teardown2 := setupTestModule(t)
	defer teardown2()
	mod2 := module2.GetInstance()

	if _, _, err := mod2.AuthService.Authenticate("Bearer " + oldAccess); err == nil {
		t.Fatal("invalidated access token must not become usable again after restart")
	}
	_, err = mod2.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: oldRefresh}, oldAccess)
	requireUnauthorized(t, err)
	if _, _, err := mod2.AuthService.Authenticate("Bearer " + renewed.AccessToken); err != nil {
		t.Fatalf("rotated access token must authenticate after restart: %v", err)
	}
}

// When the database is unavailable, renewal must return a recognizable error
// (a 5xx ApiError with a message) — never panic and never an empty success.
func TestRenewTokenDatabaseUnavailable(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	auth := signupRotationUser(t, module, email)

	// Simulate a database outage by closing the connection pool.
	mod.DB.Disconnect()

	tokens, err := mod.AuthService.RenewToken(
		&dto.TokenRefresh{RefreshToken: auth.Tokens.RefreshToken},
		auth.Tokens.AccessToken,
	)
	if err == nil {
		t.Fatal("renewal must fail when the database is unavailable")
	}
	if tokens != nil {
		t.Fatalf("renewal must not return tokens when the database is unavailable: %+v", tokens)
	}
	var apiErr network.ApiError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected a recognizable ApiError, got: %T %v", err, err)
	}
	if apiErr.GetCode() < 500 {
		t.Fatalf("expected a 5xx error for database outage, got %d", apiErr.GetCode())
	}
	if apiErr.GetMessage() == "" {
		t.Fatal("error must carry a recognizable message")
	}
}

// A long sequential chain of renewals must keep working (every new pair is
// immediately usable for the next rotation) and stay within the latency
// budget: at most 1 failure in 200 renewals and p95 <= 150ms.
func TestRenewTokenSequentialChainLatency(t *testing.T) {
	module, teardown := setupTestModule(t)
	defer teardown()
	mod := module.GetInstance()

	email := uniqueTestEmail()
	t.Cleanup(func() { _, _ = mod.UserService.RemoveUserByEmail(email) })

	auth := signupRotationUser(t, module, email)
	access := auth.Tokens.AccessToken
	refresh := auth.Tokens.RefreshToken

	const total = 200
	const warmup = 5

	durations := make([]time.Duration, 0, total)
	failures := 0
	for i := 0; i < total+warmup; i++ {
		start := time.Now()
		tokens, err := mod.AuthService.RenewToken(&dto.TokenRefresh{RefreshToken: refresh}, access)
		if err != nil {
			// A failed renewal must leave the old pair intact so the client
			// can retry with it.
			failures++
			continue
		}
		if tokens == nil || tokens.AccessToken == "" || tokens.RefreshToken == "" {
			t.Fatalf("iteration %d: renewal returned empty tokens", i)
		}
		access = tokens.AccessToken
		refresh = tokens.RefreshToken
		if i >= warmup {
			durations = append(durations, time.Since(start))
		}
	}

	if failures > 1 {
		t.Fatalf("expected at most 1 failure in %d renewals, got %d", total, failures)
	}
	if len(durations) == 0 {
		t.Fatal("no successful renewals recorded")
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(math.Ceil(0.95*float64(len(durations))))-1]
	t.Logf("renewal latency: p95=%v samples=%d failures=%d", p95, len(durations), failures)
	if p95 > 150*time.Millisecond {
		t.Fatalf("renewal p95 latency %v exceeds 150ms", p95)
	}

	if _, _, err := mod.AuthService.Authenticate("Bearer " + access); err != nil {
		t.Fatalf("final access token of the chain must authenticate: %v", err)
	}
}
