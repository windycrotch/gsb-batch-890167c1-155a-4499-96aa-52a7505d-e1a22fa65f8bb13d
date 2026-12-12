package iamspanner

import (
	"bytes"
	"context"
	"fmt"

	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/spanner"
	"go.einride.tech/iam/iamspanner/iamspannerdb"
)

// iamPolicyVersionsTable stores the current version of the policy for each
// resource. The version is written in the same transaction as the policy
// bindings and is part of the policy etag, which makes an etag correspond to
// exactly one stored policy version. This is what makes a stale write fail
// even when its content is identical to the currently stored policy, and what
// makes an empty write update the etag.
const iamPolicyVersionsTable = "iam_policy_versions"

// iamPolicyBindingRow is a stored policy binding row, including its full
// primary key so that it can be deleted exactly when the policy is replaced.
type iamPolicyBindingRow struct {
	Resource     string
	BindingIndex int64
	Role         string
	MemberIndex  int64
	Member       string
}

// iamPolicyState is the persisted state of the IAM policy for a single resource.
type iamPolicyState struct {
	// version is the stored policy version. It is zero for resources that have
	// never been written through SetIamPolicy or ReadWritePolicy, which is also
	// the case for policies written directly to storage.
	version int64
	// bindings are the stored binding rows for the resource.
	bindings []iamPolicyBindingRow
	// policy is the stored policy, without an etag.
	policy *iampb.Policy
	// etag is the etag for the stored policy version and content.
	etag []byte
}

// readPolicyStateInTransaction reads the stored policy version and bindings for
// a resource within the provided transaction.
//
// The version and the binding rows are written in the same transaction and read
// from the same snapshot, so the returned etag always corresponds to exactly
// the returned bindings.
func (s *IAMServer) readPolicyStateInTransaction(
	ctx context.Context,
	tx ReadTransaction,
	resource string,
) (*iamPolicyState, error) {
	version, err := readPolicyVersionInTransaction(ctx, tx, resource)
	if err != nil {
		return nil, s.handleStorageError(ctx, err)
	}
	state := &iamPolicyState{
		version: version,
		policy:  &iampb.Policy{},
	}
	iamPolicyBindings := iamspannerdb.Descriptor().IamPolicyBindings()
	var currentBindingIndex int64 = -1
	if err := tx.Read(
		ctx,
		iamPolicyBindings.TableName(),
		spanner.Key{resource}.AsPrefix(),
		[]string{
			iamPolicyBindings.Resource().ColumnName(),
			iamPolicyBindings.BindingIndex().ColumnName(),
			iamPolicyBindings.Role().ColumnName(),
			iamPolicyBindings.MemberIndex().ColumnName(),
			iamPolicyBindings.Member().ColumnName(),
		},
	).Do(func(row *spanner.Row) error {
		var rowResource string
		if err := row.Column(0, &rowResource); err != nil {
			return err
		}
		// Prefix reads also match resources that have the requested resource as
		// a string prefix (for example "resources/1" matches "resources/10"), so
		// only exact matches are part of this resource's policy.
		if rowResource != resource {
			return nil
		}
		var bindingIndex int64
		if err := row.Column(1, &bindingIndex); err != nil {
			return err
		}
		var role string
		if err := row.Column(2, &role); err != nil {
			return err
		}
		var memberIndex int64
		if err := row.Column(3, &memberIndex); err != nil {
			return err
		}
		var member string
		if err := row.Column(4, &member); err != nil {
			return err
		}
		state.bindings = append(state.bindings, iamPolicyBindingRow{
			Resource:     rowResource,
			BindingIndex: bindingIndex,
			Role:         role,
			MemberIndex:  memberIndex,
			Member:       member,
		})
		if bindingIndex != currentBindingIndex {
			currentBindingIndex = bindingIndex
			state.policy.Bindings = append(state.policy.Bindings, &iampb.Binding{Role: role})
		}
		last := state.policy.Bindings[len(state.policy.GetBindings())-1]
		last.Members = append(last.Members, member)
		return nil
	}); err != nil {
		return nil, s.handleStorageError(ctx, err)
	}
	etag, err := computeETag(state.version, state.policy)
	if err != nil {
		return nil, err
	}
	state.etag = etag
	return state, nil
}

// readPolicyVersionInTransaction reads the stored policy version for a
// resource. Resources without a stored version have version zero.
func readPolicyVersionInTransaction(
	ctx context.Context,
	tx ReadTransaction,
	resource string,
) (int64, error) {
	var version int64
	if err := tx.Read(
		ctx,
		iamPolicyVersionsTable,
		spanner.Key{resource},
		[]string{"version"},
	).Do(func(row *spanner.Row) error {
		return row.Column(0, &version)
	}); err != nil {
		return 0, err
	}
	return version, nil
}

// iamPolicyVersionMutation returns the mutation that stores the provided policy
// version for a resource.
func iamPolicyVersionMutation(resource string, version int64) *spanner.Mutation {
	return spanner.InsertOrUpdate(
		iamPolicyVersionsTable,
		[]string{"resource", "version"},
		[]interface{}{resource, version},
	)
}

// ReadPolicyInTransaction reads the IAM policy for a resource within the provided transaction.
func (s *IAMServer) ReadPolicyInTransaction(
	ctx context.Context,
	tx ReadTransaction,
	resource string,
) (*iampb.Policy, error) {
	state, err := s.readPolicyStateInTransaction(ctx, tx, resource)
	if err != nil {
		return nil, err
	}
	policy := clonePolicyWithoutETag(state.policy)
	policy.Etag = state.etag
	return policy, nil
}

// ReadWritePolicy enables the caller to modify a policy in a read-write transaction.
func (s *IAMServer) ReadWritePolicy(
	ctx context.Context,
	resource string,
	fn func(*iampb.Policy) (*iampb.Policy, error),
) (*iampb.Policy, error) {
	// Serialize read-modify-write cycles for the same resource. Without this,
	// two concurrent cycles could both read the same policy version and both
	// commit, silently overwriting each other.
	unlock := s.lockPolicy(resource)
	defer unlock()
	var result *iampb.Policy
	if _, err := s.client.ReadWriteTransaction(
		ctx,
		func(ctx context.Context, tx *spanner.ReadWriteTransaction) error {
			state, err := s.readPolicyStateInTransaction(ctx, tx, resource)
			if err != nil {
				return err
			}
			current := clonePolicyWithoutETag(state.policy)
			current.Etag = state.etag
			updated, err := fn(current)
			if err != nil {
				return err
			}
			newPolicy := clonePolicyWithoutETag(updated)
			newVersion := state.version + 1
			etag, err := computeETag(newVersion, newPolicy)
			if err != nil {
				return err
			}
			mutations := replaceIAMPolicyMutations(resource, state.bindings, newPolicy)
			mutations = append(mutations, iamPolicyVersionMutation(resource, newVersion))
			if err := tx.BufferWrite(mutations); err != nil {
				return err
			}
			result = clonePolicyWithoutETag(newPolicy)
			result.Etag = etag
			return nil
		},
	); err != nil {
		return nil, s.handleStorageError(ctx, err)
	}
	return result, nil
}

// policyEtagMatches reports whether the provided etag matches the currently
// stored policy for the resource.
func (s *IAMServer) policyEtagMatches(ctx context.Context, resource string, etag []byte) (bool, error) {
	tx := s.client.ReadOnlyTransaction()
	defer tx.Close()
	state, err := s.readPolicyStateInTransaction(ctx, tx, resource)
	if err != nil {
		return false, err
	}
	return bytes.Equal(state.etag, etag), nil
}

// ValidatePolicyFreshnessInTransaction validates the freshness of an IAM policy for a resource
// within the provided transaction.
func (s *IAMServer) ValidatePolicyFreshnessInTransaction(
	ctx context.Context,
	tx ReadTransaction,
	resource string,
	etag []byte,
) (bool, error) {
	if len(etag) == 0 {
		return true, nil
	}
	state, err := s.readPolicyStateInTransaction(ctx, tx, resource)
	if err != nil {
		return false, fmt.Errorf("validate freshness: %w", err)
	}
	return bytes.Equal(state.etag, etag), nil
}
