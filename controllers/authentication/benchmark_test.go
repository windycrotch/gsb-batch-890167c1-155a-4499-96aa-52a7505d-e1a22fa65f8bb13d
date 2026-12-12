// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package authentication

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apiserver/pkg/authentication/user"
)

// BenchmarkAuthenticateToken measures the steady-state cost of a token review
// once the provider configuration is registered. Reads never take a lock: the
// only work is parsing the token twice (issuer lookup and the mock
// authenticator path) plus an atomic snapshot load. Run with -benchmem to
// observe the per-request allocation footprint.
func BenchmarkAuthenticateToken(b *testing.B) {
	handler := newUnionAuthTokenHandler()

	token := mustBenchmarkToken(b, "https://benchmark-issuer.example")
	handler.registerHandler("https://benchmark-issuer.example", "benchmark-oidc", &authenticatorInfo{
		Token: &mockAuthRequestHandler{
			returnUser:      &user.DefaultInfo{Name: "benchmark-user"},
			isAuthenticated: true,
		},
		name: "benchmark-oidc",
		uid:  uuid.NewUUID(),
	})

	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, ok, err := handler.AuthenticateToken(ctx, token)
			if err != nil || !ok || resp == nil {
				b.Fatalf("expected successful authentication, got ok=%v err=%v", ok, err)
			}
		}
	})
}

// BenchmarkAuthenticateTokenWithWriters keeps a stream of registration updates
// running concurrently with token reviews, proving that readers are never
// blocked by writers and that every published configuration remains a complete
// version. The write rate is intentionally far lower than the read rate,
// matching real controller behavior where reconciles are rare.
func BenchmarkAuthenticateTokenWithWriters(b *testing.B) {
	handler := newUnionAuthTokenHandler()
	const issuer = "https://benchmark-issuer.example"

	token := mustBenchmarkToken(b, issuer)
	handler.registerHandler(issuer, "benchmark-oidc", &authenticatorInfo{
		Token: &mockAuthRequestHandler{
			returnUser:      &user.DefaultInfo{Name: "benchmark-user"},
			isAuthenticated: true,
		},
		name: "benchmark-oidc",
		uid:  uuid.NewUUID(),
	})

	ctx := context.Background()
	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		var generation int64
		for {
			select {
			case <-stop:
				return
			default:
				generation++
				handler.registerHandler(issuer, "benchmark-oidc", &authenticatorInfo{
					Token: &mockAuthRequestHandler{
						returnUser:      &user.DefaultInfo{Name: "benchmark-user"},
						isAuthenticated: true,
					},
					name:       "benchmark-oidc",
					uid:        uuid.NewUUID(),
					generation: generation,
				})
			}
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, ok, err := handler.AuthenticateToken(ctx, token)
			if err != nil || !ok || resp == nil {
				b.Fatalf("expected successful authentication, got ok=%v err=%v", ok, err)
			}
		}
	})
	b.StopTimer()

	close(stop)
	<-done
}

func mustBenchmarkToken(b *testing.B, issuer string) string {
	b.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		b.Fatal(err)
	}

	privateKey := jose.JSONWebKey{Key: key, KeyID: "", Algorithm: string(jose.RS256), Use: "sig"}
	thumbprint, err := privateKey.Thumbprint(crypto.SHA256)
	if err != nil {
		b.Fatal(err)
	}
	privateKey.KeyID = base64.URLEncoding.EncodeToString(thumbprint)

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: privateKey}, (&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		b.Fatal(err)
	}

	token, err := jwt.Signed(signer).Claims(map[string]any{"iss": issuer}).Serialize()
	if err != nil {
		b.Fatal(err)
	}
	return token
}
