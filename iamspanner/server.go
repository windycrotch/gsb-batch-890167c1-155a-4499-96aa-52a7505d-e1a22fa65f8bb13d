package iamspanner

import (
	"context"
	"fmt"
	"hash/crc32"
	"sync"

	"cloud.google.com/go/iam/admin/apiv1/adminpb"
	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/spanner"
	"go.einride.tech/iam/iamcaller"
	"go.einride.tech/iam/iammember"
	"go.einride.tech/iam/iamregistry"
	"go.einride.tech/iam/iamspanner/iamspannerdb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// IAMServer is a Spanner implementation of the iampb.IAMPolicyServer interface.
type IAMServer struct {
	iampb.UnimplementedIAMPolicyServer
	adminpb.UnimplementedIAMServer
	client         *spanner.Client
	roles          *iamregistry.Roles
	callerResolver iamcaller.Resolver
	config         ServerConfig
	// policyLocks serializes policy writes per resource within this process. It
	// is a defense in depth in addition to the optimistic concurrency check,
	// and it is also required for storage implementations that do not enforce
	// conflicts between concurrent read-write transactions.
	policyLocks keyedMutex
}

// keyedMutex provides a mutex per string key.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedMutexEntry
}

type keyedMutexEntry struct {
	mu   sync.Mutex
	refs int
}

// Lock locks the mutex for the provided key and returns the unlock function.
func (k *keyedMutex) Lock(key string) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*keyedMutexEntry)
	}
	entry, ok := k.locks[key]
	if !ok {
		entry = &keyedMutexEntry{}
		k.locks[key] = entry
	}
	entry.refs++
	k.mu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		k.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}

// ServerConfig configures a Spanner IAM policy server.
type ServerConfig struct {
	// ErrorHook is called when errors occur in the IAMServer.
	ErrorHook func(context.Context, error)
	// ValidateMember is a custom IAM member validator.
	// When not provided, iammember.Validate will be used.
	ValidateMember func(string) error
}

// ReadTransaction is an interface for Spanner read transactions.
type ReadTransaction interface {
	Read(context.Context, string, spanner.KeySet, []string) *spanner.RowIterator
	ReadWithOptions(context.Context, string, spanner.KeySet, []string, *spanner.ReadOptions) *spanner.RowIterator
}

// NewIAMServer creates a new Spanner IAM policy server.
func NewIAMServer(
	client *spanner.Client,
	roles []*adminpb.Role,
	callerResolver iamcaller.Resolver,
	config ServerConfig,
) (*IAMServer, error) {
	rolesRegistry, err := iamregistry.NewRoles(roles...)
	if err != nil {
		return nil, fmt.Errorf("new IAM server: %w", err)
	}
	s := &IAMServer{
		client:         client,
		config:         config,
		roles:          rolesRegistry,
		callerResolver: callerResolver,
	}
	return s, nil
}

func (s *IAMServer) validateMember(member string) error {
	if s.config.ValidateMember != nil {
		return s.config.ValidateMember(member)
	}
	return iammember.Validate(member)
}

// lockPolicy serializes policy writes for a resource and returns the unlock
// function.
func (s *IAMServer) lockPolicy(resource string) func() {
	return s.policyLocks.Lock(resource)
}

// replaceIAMPolicyMutations returns mutations that replace the stored binding
// rows with the bindings of the provided policy. Rows that exist in both the
// old and the new policy are left untouched, which both minimizes writes and
// avoids mutating the same row twice in a single commit.
func replaceIAMPolicyMutations(
	resource string,
	stored []iamPolicyBindingRow,
	policy *iampb.Policy,
) []*spanner.Mutation {
	newRows := bindingRows(resource, policy)
	type rowKey struct {
		bindingIndex int64
		role         string
		memberIndex  int64
		member       string
	}
	storedKeys := make(map[rowKey]struct{}, len(stored))
	for _, binding := range stored {
		storedKeys[rowKey{binding.BindingIndex, binding.Role, binding.MemberIndex, binding.Member}] = struct{}{}
	}
	newKeys := make(map[rowKey]struct{}, len(newRows))
	for _, row := range newRows {
		newKeys[rowKey{row.BindingIndex, row.Role, row.MemberIndex, row.Member}] = struct{}{}
	}
	mutations := make([]*spanner.Mutation, 0, len(stored)+len(newRows))
	for _, binding := range stored {
		key := rowKey{binding.BindingIndex, binding.Role, binding.MemberIndex, binding.Member}
		if _, ok := newKeys[key]; !ok {
			mutations = append(mutations, spanner.Delete(
				iamspannerdb.Descriptor().IamPolicyBindings().TableName(),
				iamspannerdb.IamPolicyBindingsKey{
					Resource:     binding.Resource,
					BindingIndex: binding.BindingIndex,
					Role:         binding.Role,
					MemberIndex:  binding.MemberIndex,
					Member:       binding.Member,
				}.SpannerKey(),
			))
		}
	}
	for _, row := range newRows {
		key := rowKey{row.BindingIndex, row.Role, row.MemberIndex, row.Member}
		if _, ok := storedKeys[key]; ok {
			continue
		}
		spannerRow := &iamspannerdb.IamPolicyBindingsRow{
			Resource:     resource,
			BindingIndex: row.BindingIndex,
			Role:         row.Role,
			MemberIndex:  row.MemberIndex,
			Member:       row.Member,
		}
		mutations = append(mutations, spanner.Insert(spannerRow.Mutate()))
	}
	return mutations
}

// bindingRows returns the binding rows for the provided policy.
func bindingRows(resource string, policy *iampb.Policy) []iamPolicyBindingRow {
	var rows []iamPolicyBindingRow
	for i, binding := range policy.GetBindings() {
		for j, member := range binding.GetMembers() {
			rows = append(rows, iamPolicyBindingRow{
				Resource:     resource,
				BindingIndex: int64(i),
				Role:         binding.GetRole(),
				MemberIndex:  int64(j),
				Member:       member,
			})
		}
	}
	return rows
}

func (s *IAMServer) logError(ctx context.Context, err error) {
	if s.config.ErrorHook != nil {
		s.config.ErrorHook(ctx, err)
	}
}

func (s *IAMServer) handleStorageError(ctx context.Context, err error) error {
	s.logError(ctx, err)
	switch code := status.Code(err); code {
	case codes.Aborted, codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		return status.Error(code, "transient storage error")
	default:
		return status.Error(codes.Internal, "storage error")
	}
}

// clonePolicyWithoutETag returns a deep copy of the policy without an etag.
func clonePolicyWithoutETag(policy *iampb.Policy) *iampb.Policy {
	if policy == nil {
		return &iampb.Policy{}
	}
	clone := proto.Clone(policy).(*iampb.Policy)
	clone.Etag = nil
	return clone
}

// computeETag computes the etag for a policy version and content.
func computeETag(version int64, policy *iampb.Policy) ([]byte, error) {
	clone := clonePolicyWithoutETag(policy)
	data, err := proto.Marshal(clone)
	if err != nil {
		return nil, fmt.Errorf("compute etag: %w", err)
	}
	return []byte(fmt.Sprintf("W/%d-%d-%08X", version, len(data), crc32.ChecksumIEEE(data))), nil
}
