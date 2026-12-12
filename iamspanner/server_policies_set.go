package iamspanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/spanner"
	"go.einride.tech/aip/resourcename"
	"go.einride.tech/aip/validation"
	"go.einride.tech/iam/iamresource"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errPolicyConflict is returned from a SetIamPolicy transaction when the
// request etag does not match the currently stored policy version. It is a
// plain error so that the Spanner client does not retry the transaction: the
// conflict is not transient from the caller's point of view.
var errPolicyConflict = errors.New("policy etag conflict")

// InsideSetIamPolicyTransaction describes a function that is called within the spanner.ReadWriteTransaction in
// IAMServer.SetIamPolicyWithFunctionsInTransaction. The policy provided is the request policy that is applied
// afterwards. If the function returns a non-nil error, the transaction will not be committed.
type InsideSetIamPolicyTransaction func(context.Context, *spanner.ReadWriteTransaction, *iampb.Policy) error

// SetIamPolicy implements iampb.IAMPolicyServer.
func (s *IAMServer) SetIamPolicy(
	ctx context.Context,
	request *iampb.SetIamPolicyRequest,
) (*iampb.Policy, error) {
	return s.SetIamPolicyWithFunctionsInTransaction(ctx, request)
}

// SetIamPolicyWithFunctionsInTransaction handles a SetIamPolicy request but allows for functions to be called
// within the spanner.ReadWriteTransaction.
func (s *IAMServer) SetIamPolicyWithFunctionsInTransaction(
	ctx context.Context,
	request *iampb.SetIamPolicyRequest,
	fns ...InsideSetIamPolicyTransaction,
) (*iampb.Policy, error) {
	if err := s.validateSetIamPolicyRequest(request); err != nil {
		return nil, err
	}
	// Serialize writes to the same resource. The optimistic etag check below is
	// the authoritative conflict detector; this lock additionally protects
	// storage implementations that do not enforce conflicts between concurrent
	// read-write transactions.
	unlock := s.lockPolicy(request.GetResource())
	defer unlock()

	// Reject a stale etag before opening a read-write transaction. The lock
	// guarantees that no write for this resource can interleave between this
	// check and the transaction below, which lets all but one of a burst of
	// competing writers with the same stale etag fail without a write.
	if etag := request.GetPolicy().GetEtag(); len(etag) > 0 {
		fresh, err := s.policyEtagMatches(ctx, request.GetResource(), etag)
		if err != nil {
			return nil, s.handleStorageError(ctx, err)
		}
		if !fresh {
			return nil, status.Error(codes.Aborted, "resource freshness validation failed")
		}
	}

	var (
		fresh  bool
		result *iampb.Policy
	)
	if _, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, tx *spanner.ReadWriteTransaction) error {
		// Reset per-attempt state: the transaction may be retried by the Spanner
		// client after an abort, and each attempt must independently prove
		// freshness against the state it observes.
		fresh = false
		result = nil
		state, err := s.readPolicyStateInTransaction(ctx, tx, request.GetResource())
		if err != nil {
			return err
		}
		// Only a request carrying the etag of the currently stored policy may
		// write. Requests without an etag are treated as unconditional writes
		// against the current state.
		if etag := request.GetPolicy().GetEtag(); len(etag) > 0 && !bytes.Equal(etag, state.etag) {
			fresh = false
			return errPolicyConflict
		}
		fresh = true

		for _, fn := range fns {
			if err := fn(ctx, tx, request.GetPolicy()); err != nil {
				return err
			}
		}

		newPolicy := clonePolicyWithoutETag(request.GetPolicy())
		newVersion := state.version + 1
		etag, err := computeETag(newVersion, newPolicy)
		if err != nil {
			return err
		}
		mutations := replaceIAMPolicyMutations(request.GetResource(), state.bindings, newPolicy)
		mutations = append(mutations, iamPolicyVersionMutation(request.GetResource(), newVersion))
		if err := tx.BufferWrite(mutations); err != nil {
			return err
		}
		result = clonePolicyWithoutETag(newPolicy)
		result.Etag = etag
		return nil
	}); err != nil {
		if errors.Is(err, errPolicyConflict) {
			fresh = false
		} else {
			return nil, s.handleStorageError(ctx, err)
		}
	}
	if !fresh {
		return nil, status.Error(codes.Aborted, "resource freshness validation failed")
	}
	return result, nil
}

func (s *IAMServer) validateSetIamPolicyRequest(request *iampb.SetIamPolicyRequest) error {
	var result validation.MessageValidator
	switch request.GetResource() {
	case iamresource.Root: // OK
	case "":
		result.AddFieldViolation("resource", "missing required field")
	default:
		if err := resourcename.Validate(request.GetResource()); err != nil {
			result.AddFieldError("resource", err)
		} else if resourcename.ContainsWildcard(request.GetResource()) {
			result.AddFieldViolation("resource", "must not contain wildcard")
		}
	}

	roleSet := map[string]bool{}
	for i, binding := range request.GetPolicy().GetBindings() {
		if binding.GetRole() == "" {
			result.AddFieldViolation(fmt.Sprintf("policy.bindings[%d].role", i), "missing required field")
		}
		if _, ok := s.roles.FindRoleByName(binding.GetRole()); !ok {
			result.AddFieldViolation(
				fmt.Sprintf("policy.bindings[%d].role", i),
				"unknown role: '%s'",
				binding.GetRole(),
			)
		}
		_, ok := roleSet[binding.GetRole()]
		if ok {
			result.AddFieldViolation(
				fmt.Sprintf("policy.bindings[%d].role", i),
				"duplicate role: '%s'",
				binding.GetRole(),
			)
		}
		roleSet[binding.GetRole()] = true

		if len(binding.GetMembers()) == 0 {
			result.AddFieldViolation(fmt.Sprintf("policy.bindings[%d].members", i), "missing required field")
		}
		memberSet := map[string]bool{}
		for j, member := range binding.GetMembers() {
			if err := s.validateMember(member); err != nil {
				result.AddFieldError(fmt.Sprintf("policy.bindings[%d].members[%d]", i, j), err)
			}
			_, ok := memberSet[member]
			if ok {
				// duplicate member
				result.AddFieldViolation(fmt.Sprintf("policy.bindings[%d].members[%d]", i, j), "duplicate member")
			}
			memberSet[member] = true
		}
	}
	return result.Err()
}
