package iamspanner

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/iam/admin/apiv1/adminpb"
	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/spanner"
	"go.einride.tech/iam/iamcaller"
	"go.einride.tech/iam/iamresource"
	"go.einride.tech/spanner-aip/spantest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"gotest.tools/v3/assert"
)

func newPolicyTestServer(t *testing.T) *IAMServer {
	t.Helper()
	fx := spantest.NewInMemoryFixture(t)
	client := fx.NewDatabaseFromDDLFiles(t, "./schema.sql")
	roles := []*adminpb.Role{
		{Name: "roles/test.admin", Title: "Admin", Description: "Admin role", IncludedPermissions: []string{"test.resources.get"}},
		{Name: "roles/test.user", Title: "User", Description: "User role", IncludedPermissions: []string{"test.resources.get"}},
		{Name: "roles/test.viewer", Title: "Viewer", Description: "Viewer role", IncludedPermissions: []string{"test.resources.get"}},
	}
	server, err := NewIAMServer(client, roles, iamcaller.FromContextResolver(), ServerConfig{
		ErrorHook: func(_ context.Context, err error) { t.Log(err) },
	})
	assert.NilError(t, err)
	return server
}

func mustPolicy(t *testing.T, server *IAMServer, resource string) *iampb.Policy {
	t.Helper()
	p, err := server.GetIamPolicy(context.Background(), &iampb.GetIamPolicyRequest{Resource: resource})
	assert.NilError(t, err)
	return p
}

func TestPolicyConcurrency(t *testing.T) {
	ctx := context.Background()
	server := newPolicyTestServer(t)
	const resource = "resources/1"
	seed, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: resource,
		Policy: &iampb.Policy{Bindings: []*iampb.Binding{
			{Role: "roles/test.admin", Members: []string{"user:a", "user:b"}},
			{Role: "roles/test.user", Members: []string{"user:c"}},
		}},
	})
	assert.NilError(t, err)

	const n = 50
	latencies := make([]time.Duration, n)
	results := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			_, results[i] = server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
				Resource: resource,
				Policy: &iampb.Policy{
					Etag: seed.GetEtag(),
					Bindings: []*iampb.Binding{
						{Role: "roles/test.admin", Members: []string{fmt.Sprintf("user:%d", i)}},
					},
				},
			})
			latencies[i] = time.Since(start)
		}(i)
	}
	wg.Wait()

	var successes, conflicts int
	for _, err := range results {
		switch status.Code(err) {
		case codes.OK:
			successes++
		case codes.Aborted:
			conflicts++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	assert.Equal(t, successes, 1)
	assert.Equal(t, conflicts, n-1)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(n*95)/100-1]
	p99 := latencies[(n*99)/100-1]
	t.Logf("p95=%s p99=%s", p95, p99)
	assert.Assert(t, p95 <= 500*time.Millisecond, "p95 %s", p95)
	assert.Assert(t, p99 <= time.Second, "p99 %s", p99)

	// The stored policy matches the single winner, and its etag matches.
	final := mustPolicy(t, server, resource)
	assert.Equal(t, 1, len(final.GetBindings()))
	assert.Equal(t, 1, len(final.GetBindings()[0].GetMembers()))
	again, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: resource,
		Policy:   &iampb.Policy{Etag: final.GetEtag(), Bindings: final.GetBindings()},
	})
	assert.NilError(t, err)
	assert.Assert(t, string(again.GetEtag()) != string(final.GetEtag()))
}

func TestPolicyRollbackLeavesBindings(t *testing.T) {
	ctx := context.Background()
	server := newPolicyTestServer(t)
	const resource = "resources/rt"
	seed, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: resource,
		Policy: &iampb.Policy{Bindings: []*iampb.Binding{
			{Role: "roles/test.admin", Members: []string{"user:a", "user:b"}},
			{Role: "roles/test.user", Members: []string{"user:c"}},
		}},
	})
	assert.NilError(t, err)
	expected := mustPolicy(t, server, resource)
	assert.DeepEqual(t, expected.GetBindings(), seed.GetBindings(), protocmp.Transform())

	for i := 0; i < 20; i++ {
		before := mustPolicy(t, server, resource)
		_, err := server.SetIamPolicyWithFunctionsInTransaction(ctx,
			&iampb.SetIamPolicyRequest{
				Resource: resource,
				Policy: &iampb.Policy{
					Etag: before.GetEtag(),
					Bindings: []*iampb.Binding{
						{Role: "roles/test.viewer", Members: []string{"user:other"}},
					},
				},
			},
			func(context.Context, *spanner.ReadWriteTransaction, *iampb.Policy) error { return nil },
			func(context.Context, *spanner.ReadWriteTransaction, *iampb.Policy) error {
				return fmt.Errorf("boom %d", i)
			},
		)
		assert.Assert(t, err != nil)
		after := mustPolicy(t, server, resource)
		assert.DeepEqual(t, before.GetBindings(), after.GetBindings(), protocmp.Transform())
		assert.Equal(t, string(before.GetEtag()), string(after.GetEtag()))
	}

	// The resource is still writable with the last known etag.
	last := mustPolicy(t, server, resource)
	_, err = server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: resource,
		Policy:   &iampb.Policy{Etag: last.GetEtag(), Bindings: []*iampb.Binding{{Role: "roles/test.user", Members: []string{"user:z"}}}},
	})
	assert.NilError(t, err)
}

func TestPolicyRootAndResourceIsolation(t *testing.T) {
	ctx := context.Background()
	server := newPolicyTestServer(t)
	rootSeed, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: iamresource.Root,
		Policy:   &iampb.Policy{Bindings: []*iampb.Binding{{Role: "roles/test.admin", Members: []string{"user:root"}}}},
	})
	assert.NilError(t, err)
	resSeed, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: "resources/1",
		Policy:   &iampb.Policy{Bindings: []*iampb.Binding{{Role: "roles/test.user", Members: []string{"user:one"}}}},
	})
	assert.NilError(t, err)

	// Rewriting the root must not touch resources/1 and vice versa.
	_, err = server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: iamresource.Root,
		Policy:   &iampb.Policy{Etag: rootSeed.GetEtag(), Bindings: []*iampb.Binding{{Role: "roles/test.viewer", Members: []string{"user:root2"}}}},
	})
	assert.NilError(t, err)
	root := mustPolicy(t, server, iamresource.Root)
	res := mustPolicy(t, server, "resources/1")
	assert.DeepEqual(t, []*iampb.Binding{{Role: "roles/test.viewer", Members: []string{"user:root2"}}}, root.GetBindings(), protocmp.Transform())
	assert.DeepEqual(t, resSeed.GetBindings(), res.GetBindings(), protocmp.Transform())
	assert.Equal(t, string(res.GetEtag()), string(resSeed.GetEtag()))

	// A stale root etag must not affect the resource write.
	_, err = server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: "resources/1",
		Policy:   &iampb.Policy{Etag: res.GetEtag(), Bindings: []*iampb.Binding{{Role: "roles/test.user", Members: []string{"user:two"}}}},
	})
	assert.NilError(t, err)
}

func TestPolicyPrefixResourceIsolation(t *testing.T) {
	ctx := context.Background()
	server := newPolicyTestServer(t)
	// "resources/1" is a string prefix of "resources/10".
	_, err := server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: "resources/1",
		Policy:   &iampb.Policy{Bindings: []*iampb.Binding{{Role: "roles/test.user", Members: []string{"user:one"}}}},
	})
	assert.NilError(t, err)
	_, err = server.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: "resources/10",
		Policy:   &iampb.Policy{Bindings: []*iampb.Binding{{Role: "roles/test.admin", Members: []string{"user:ten"}}}},
	})
	assert.NilError(t, err)
	one := mustPolicy(t, server, "resources/1")
	ten := mustPolicy(t, server, "resources/10")
	assert.DeepEqual(t, []*iampb.Binding{{Role: "roles/test.user", Members: []string{"user:one"}}}, one.GetBindings(), protocmp.Transform())
	assert.DeepEqual(t, []*iampb.Binding{{Role: "roles/test.admin", Members: []string{"user:ten"}}}, ten.GetBindings(), protocmp.Transform())
}
