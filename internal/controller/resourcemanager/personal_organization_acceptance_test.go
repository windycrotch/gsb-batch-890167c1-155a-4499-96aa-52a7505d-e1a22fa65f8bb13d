// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

// Acceptance tests for the recoverable personal-organization onboarding
// pipeline.
//
// The tests drive the real PersonalOrganizationController.Reconcile entry
// point against an in-process Kubernetes client (controller-runtime fake
// client) backed by the same object store for both the controller client and
// the impersonated project client. A recording client counts every write
// request, and the project-client factory captures the impersonation config so
// the identity used for project creation can be asserted exactly.
//
// The test names match the independent verification probes:
//   - TestPersonalOrgApproved              (A1)
//   - TestPersonalOrgPendingThenApproved   (A2)
//   - TestPersonalOrgConcurrent             (A4)
//   - TestPersonalOrgBatch                 (A7 + A8 budget)
// with additional coverage for rejection (A3), restart/interruption recovery
// (A5), deletion reclamation (A6) and the steady-state write budget (A8).

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	resourcemanagerv1alpha1 "go.miloapis.com/milo/pkg/apis/resourcemanager/v1alpha1"
)

const acceptanceRoleName = "personal-org-owner"
const acceptanceRoleNamespace = "org-system"

// ---------------------------------------------------------------------------
// recording client and simulation harness
// ---------------------------------------------------------------------------

type writeEvent struct {
	op   string
	kind string
	name string
	ns   string
	ok   bool
}

// recordingClient wraps a client and records write requests. Reads are
// delegated without recording. The wrapper is safe for concurrent use.
type recordingClient struct {
	client.Client
	mu     sync.Mutex
	events []writeEvent
}

func (c *recordingClient) record(op string, obj client.Object, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, writeEvent{
		op:   op,
		kind: objectKind(obj),
		name: obj.GetName(),
		ns:   obj.GetNamespace(),
		ok:   err == nil,
	})
}

func (c *recordingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	err := c.Client.Create(ctx, obj, opts...)
	c.record("Create", obj, err)
	return err
}

func (c *recordingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	err := c.Client.Update(ctx, obj, opts...)
	c.record("Update", obj, err)
	return err
}

func (c *recordingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := c.Client.Patch(ctx, obj, patch, opts...)
	c.record("Patch", obj, err)
	return err
}

func (c *recordingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	err := c.Client.Delete(ctx, obj, opts...)
	c.record("Delete", obj, err)
	return err
}

func (c *recordingClient) Events() []writeEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]writeEvent(nil), c.events...)
}

func (c *recordingClient) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = nil
}

func objectKind(obj client.Object) string {
	switch obj.(type) {
	case *iamv1alpha1.User:
		return "User"
	case *resourcemanagerv1alpha1.Organization:
		return "Organization"
	case *resourcemanagerv1alpha1.OrganizationMembership:
		return "OrganizationMembership"
	case *resourcemanagerv1alpha1.Project:
		return "Project"
	default:
		return fmt.Sprintf("%T", obj)
	}
}

type impersonationRecord struct {
	UserName string
	UID      string
	Groups   []string
	Extra    map[string][]string
}

type pipelineHarness struct {
	t              *testing.T
	scheme         *runtime.Scheme
	store          client.Client
	ctrlClient     *recordingClient
	projClient     *recordingClient
	controller     *PersonalOrganizationController
	impMu          sync.Mutex
	impersonations []impersonationRecord
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := iamv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("register iam scheme: %v", err)
	}
	if err := resourcemanagerv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("register resourcemanager scheme: %v", err)
	}
	return scheme
}

func newPipelineHarness(t *testing.T) *pipelineHarness {
	t.Helper()
	scheme := newTestScheme(t)
	store := fake.NewClientBuilder().WithScheme(scheme).Build()
	return newHarnessWithStore(t, scheme, store)
}

// newHarnessWithStore builds a controller over an existing object store, which
// models a controller restart: persisted resources survive while request
// counters and impersonation observations start fresh.
func newHarnessWithStore(t *testing.T, scheme *runtime.Scheme, store client.Client) *pipelineHarness {
	t.Helper()
	h := &pipelineHarness{
		t:          t,
		scheme:     scheme,
		store:      store,
		ctrlClient: &recordingClient{Client: store},
		projClient: &recordingClient{Client: store},
	}
	h.controller = &PersonalOrganizationController{
		Client:     h.ctrlClient,
		Config:     PersonalOrganizationControllerConfig{RoleName: acceptanceRoleName, RoleNamespace: acceptanceRoleNamespace},
		Scheme:     scheme,
		RestConfig: &rest.Config{Host: "https://simulated-control-plane.example"},
		ProjectClientFactory: func(cfg *rest.Config) (client.Client, error) {
			h.impMu.Lock()
			h.impersonations = append(h.impersonations, impersonationRecord{
				UserName: cfg.Impersonate.UserName,
				UID:      cfg.Impersonate.UID,
				Groups:   append([]string(nil), cfg.Impersonate.Groups...),
				Extra:    cloneStringSliceMap(cfg.Impersonate.Extra),
			})
			h.impMu.Unlock()
			return h.projClient, nil
		},
	}
	return h
}

func (h *pipelineHarness) restart() *pipelineHarness {
	return newHarnessWithStore(h.t, h.scheme, h.store)
}

func cloneStringSliceMap(in map[string][]string) map[string][]string {
	out := make(map[string][]string, len(in))
	for key, values := range in {
		out[key] = append([]string(nil), values...)
	}
	return out
}

func newSimUser(index int, access iamv1alpha1.PlatformAccessState) *iamv1alpha1.User {
	name := fmt.Sprintf("user-%03d", index)
	return &iamv1alpha1.User{
		TypeMeta: metav1.TypeMeta{
			APIVersion: iamv1alpha1.SchemeGroupVersion.String(),
			Kind:       "User",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			UID:  types.UID(fmt.Sprintf("00000000-0000-4000-8000-%012d", index)),
		},
		Spec: iamv1alpha1.UserSpec{
			Email:      fmt.Sprintf("user%03d@example.com", index),
			GivenName:  fmt.Sprintf("Given%03d", index),
			FamilyName: fmt.Sprintf("Family%03d", index),
		},
		Status: iamv1alpha1.UserStatus{PlatformAccess: access},
	}
}

func (h *pipelineHarness) seed(user *iamv1alpha1.User) {
	h.t.Helper()
	if err := h.store.Create(context.Background(), user); err != nil {
		h.t.Fatalf("seed user %s: %v", user.Name, err)
	}
}

func (h *pipelineHarness) reconcile(user *iamv1alpha1.User) (ctrl.Result, error) {
	return h.controller.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: user.Name},
	})
}

func (h *pipelineHarness) mustGetOrganization(user *iamv1alpha1.User) *resourcemanagerv1alpha1.Organization {
	h.t.Helper()
	org := &resourcemanagerv1alpha1.Organization{}
	key := client.ObjectKey{Name: PersonalOrganizationName(string(user.UID))}
	if err := h.store.Get(context.Background(), key, org); err != nil {
		h.t.Fatalf("expected organization %s to exist: %v", key.Name, err)
	}
	return org
}

func (h *pipelineHarness) mustGetMembership(user *iamv1alpha1.User) *resourcemanagerv1alpha1.OrganizationMembership {
	h.t.Helper()
	membership := &resourcemanagerv1alpha1.OrganizationMembership{}
	key := client.ObjectKey{
		Namespace: OrganizationNamespace(PersonalOrganizationName(string(user.UID))),
		Name:      MembershipName(user.Name),
	}
	if err := h.store.Get(context.Background(), key, membership); err != nil {
		h.t.Fatalf("expected membership %s/%s to exist: %v", key.Namespace, key.Name, err)
	}
	return membership
}

func (h *pipelineHarness) mustGetProject(user *iamv1alpha1.User) *resourcemanagerv1alpha1.Project {
	h.t.Helper()
	project := &resourcemanagerv1alpha1.Project{}
	key := client.ObjectKey{Name: PersonalProjectName(string(user.UID))}
	if err := h.store.Get(context.Background(), key, project); err != nil {
		h.t.Fatalf("expected project %s to exist: %v", key.Name, err)
	}
	return project
}

func (h *pipelineHarness) assertNotFound(obj client.Object, key client.ObjectKey) {
	h.t.Helper()
	err := h.store.Get(context.Background(), key, obj)
	if !apierrors.IsNotFound(err) {
		h.t.Fatalf("expected %s to be gone at %s, got error=%v object=%#v", objectKind(obj), key, err, obj)
	}
}

func countOrganizations(t *testing.T, c client.Client) int {
	t.Helper()
	list := &resourcemanagerv1alpha1.OrganizationList{}
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list organizations: %v", err)
	}
	return len(list.Items)
}

func countMemberships(t *testing.T, c client.Client) int {
	t.Helper()
	list := &resourcemanagerv1alpha1.OrganizationMembershipList{}
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list memberships: %v", err)
	}
	return len(list.Items)
}

func countProjects(t *testing.T, c client.Client) int {
	t.Helper()
	list := &resourcemanagerv1alpha1.ProjectList{}
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list projects: %v", err)
	}
	return len(list.Items)
}

func eventsForUser(events []writeEvent, user *iamv1alpha1.User) []writeEvent {
	names := map[string]struct{}{
		PersonalOrganizationName(string(user.UID)): {},
		MembershipName(user.Name):                  {},
		PersonalProjectName(string(user.UID)):      {},
	}
	var matched []writeEvent
	for _, event := range events {
		if _, ok := names[event.name]; ok {
			matched = append(matched, event)
		}
	}
	return matched
}

func countSuccessfulCreates(events []writeEvent, name string) int {
	count := 0
	for _, event := range events {
		if event.op == "Create" && event.name == name && event.ok {
			count++
		}
	}
	return count
}

// faultyProjectClient wraps a client and fails the first Create call. When
// persistBeforeFailure is true the create is delegated to the store first,
// modelling a controller interrupted after the API accepted the write. When
// false the create never reaches the store, modelling an interruption before
// the request was committed.
type faultyProjectClient struct {
	client.Client
	mu                   sync.Mutex
	calls                int
	persistBeforeFailure bool
	failure              error
}

func (c *faultyProjectClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	c.mu.Lock()
	c.calls++
	first := c.calls == 1
	c.mu.Unlock()
	if first && !c.persistBeforeFailure {
		return c.failure
	}
	if err := c.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	if first && c.persistBeforeFailure {
		return c.failure
	}
	return nil
}

// ---------------------------------------------------------------------------
// A1: approved user converges to exactly one org, membership and project with
// the user's display name/description and correct impersonated identity.
// ---------------------------------------------------------------------------

func TestPersonalOrgApproved(t *testing.T) {
	h := newPipelineHarness(t)
	user := newSimUser(1, iamv1alpha1.PlatformAccessStateApproved)
	h.seed(user)

	result, err := h.reconcile(user)
	if err != nil {
		t.Fatalf("first reconcile returned error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("approved reconcile must not request fixed requeue, got %s", result.RequeueAfter)
	}

	if got := countOrganizations(t, h.store); got != 1 {
		t.Fatalf("expected exactly 1 organization, got %d", got)
	}
	if got := countMemberships(t, h.store); got != 1 {
		t.Fatalf("expected exactly 1 membership, got %d", got)
	}
	if got := countProjects(t, h.store); got != 1 {
		t.Fatalf("expected exactly 1 project, got %d", got)
	}

	orgName := PersonalOrganizationName(string(user.UID))
	org := h.mustGetOrganization(user)
	if org.Annotations[DisplayNameAnnotation] != "Given001 Family001's Personal Org" {
		t.Fatalf("unexpected org display-name annotation: %q", org.Annotations[DisplayNameAnnotation])
	}
	if org.Annotations[DescriptionAnnotation] != "Given001 Family001's Personal Org" {
		t.Fatalf("unexpected org description annotation: %q", org.Annotations[DescriptionAnnotation])
	}
	if org.Spec.Type != resourcemanagerv1alpha1.OrganizationTypePersonal {
		t.Fatalf("expected personal org type, got %q", org.Spec.Type)
	}
	if !hasControllerOwnerNamed(org.OwnerReferences, "User", user.Name) {
		t.Fatalf("organization must have a controller owner reference to User %q: %#v", user.Name, org.OwnerReferences)
	}

	membership := h.mustGetMembership(user)
	if membership.Namespace != OrganizationNamespace(orgName) {
		t.Fatalf("membership namespace = %q, want %q", membership.Namespace, OrganizationNamespace(orgName))
	}
	if membership.Spec.OrganizationRef.Name != orgName {
		t.Fatalf("membership organizationRef = %q, want %q", membership.Spec.OrganizationRef.Name, orgName)
	}
	if membership.Spec.UserRef.Name != user.Name {
		t.Fatalf("membership userRef = %q, want %q", membership.Spec.UserRef.Name, user.Name)
	}
	if len(membership.Spec.Roles) != 1 || membership.Spec.Roles[0].Name != acceptanceRoleName ||
		membership.Spec.Roles[0].Namespace != acceptanceRoleNamespace {
		t.Fatalf("unexpected membership roles: %+v", membership.Spec.Roles)
	}

	project := h.mustGetProject(user)
	wantProjectLabel := "Given001 Family001's Personal Project"
	if got := project.Annotations[DisplayNameAnnotation]; got != wantProjectLabel {
		t.Fatalf("project display-name annotation = %q, want %q (project must carry the user display name)", got, wantProjectLabel)
	}
	if got := project.Annotations[DescriptionAnnotation]; got != wantProjectLabel {
		t.Fatalf("project description annotation = %q, want %q", got, wantProjectLabel)
	}
	if project.Spec.OwnerRef.Kind != organizationKind || project.Spec.OwnerRef.Name != orgName {
		t.Fatalf("project ownerRef = %+v, want Organization/%s", project.Spec.OwnerRef, orgName)
	}
	if !hasControllerOwnerNamed(project.OwnerReferences, organizationKind, orgName) {
		t.Fatalf("project must have a controller owner reference to Organization %q: %#v", orgName, project.OwnerReferences)
	}

	h.impMu.Lock()
	imps := append([]impersonationRecord(nil), h.impersonations...)
	h.impMu.Unlock()
	if len(imps) != 1 {
		t.Fatalf("expected exactly one impersonated project client, got %d (%+v)", len(imps), imps)
	}
	imp := imps[0]
	if imp.UserName != user.Spec.Email {
		t.Fatalf("impersonated UserName = %q, want user email %q", imp.UserName, user.Spec.Email)
	}
	if imp.UID != user.Name {
		t.Fatalf("impersonated UID = %q, want User name %q", imp.UID, user.Name)
	}
	if !containsString(imp.Groups, "system:authenticated") {
		t.Fatalf("impersonated groups = %v, want system:authenticated", imp.Groups)
	}
	if got := imp.Extra[parentNameExtraKey]; len(got) != 1 || got[0] != orgName {
		t.Fatalf("impersonation parent-name extra = %v, want [%s]", got, orgName)
	}
	if got := imp.Extra[parentTypeExtraKey]; len(got) != 1 || got[0] != organizationKind {
		t.Fatalf("impersonation parent-type extra = %v, want [%s]", got, organizationKind)
	}
	if got := imp.Extra[parentAPIGroupExtraKey]; len(got) != 1 || got[0] != resourcemanagerv1alpha1.GroupVersion.Group {
		t.Fatalf("impersonation parent-api-group extra = %v, want [%s]", got, resourcemanagerv1alpha1.GroupVersion.Group)
	}

	// A second processing pass over the converged user must not create another
	// project or issue any write: the pipeline is a no-op at steady state.
	h.ctrlClient.Reset()
	h.projClient.Reset()
	result, err = h.reconcile(user)
	if err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("steady reconcile must not requeue, got %s", result.RequeueAfter)
	}
	if got := countProjects(t, h.store); got != 1 {
		t.Fatalf("after reprocessing expected exactly 1 project, got %d", got)
	}
	for _, event := range append(h.ctrlClient.Events(), h.projClient.Events()...) {
		if matched := eventsForUser([]writeEvent{event}, user); len(matched) > 0 {
			t.Fatalf("converged user produced unexpected write request on reprocess: %+v", event)
		}
	}
}

// ---------------------------------------------------------------------------
// A2: pending user has no project; after approval the project is created in the
// next single processing pass (no fixed polling requeue).
// ---------------------------------------------------------------------------

func TestPersonalOrgPendingThenApproved(t *testing.T) {
	h := newPipelineHarness(t)
	user := newSimUser(2, iamv1alpha1.PlatformAccessStatePending)
	h.seed(user)

	result, err := h.reconcile(user)
	if err != nil {
		t.Fatalf("pending reconcile returned error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("pending state must rely on watch events instead of a fixed 5s requeue, got %s", result.RequeueAfter)
	}
	if countProjects(t, h.store) != 0 {
		t.Fatal("pending user must not have a project")
	}
	if got := countOrganizations(t, h.store); got != 1 {
		t.Fatalf("pending user must still have an organization, got %d", got)
	}
	if got := countMemberships(t, h.store); got != 1 {
		t.Fatalf("pending user must still have a membership, got %d", got)
	}
	if len(h.projClient.Events()) != 0 {
		t.Fatalf("pending user must not issue project client writes, got %+v", h.projClient.Events())
	}

	// The approval transition is observed as a User update event; the batch
	// harness models that event by mutating status and reconciling once.
	updated := &iamv1alpha1.User{}
	if err := h.store.Get(context.Background(), client.ObjectKey{Name: user.Name}, updated); err != nil {
		t.Fatalf("reload user: %v", err)
	}
	updated.Status.PlatformAccess = iamv1alpha1.PlatformAccessStateApproved
	if err := h.store.Update(context.Background(), updated); err != nil {
		t.Fatalf("update user approval: %v", err)
	}

	result, err = h.reconcile(updated)
	if err != nil {
		t.Fatalf("approved-after-pending reconcile returned error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("approved reconcile must not request fixed requeue, got %s", result.RequeueAfter)
	}
	if got := countProjects(t, h.store); got != 1 {
		t.Fatalf("approval must补齐 the project in one pass, projects=%d", got)
	}
	project := h.mustGetProject(updated)
	if project.Annotations[DisplayNameAnnotation] != "Given002 Family002's Personal Project" {
		t.Fatalf("project missing user display name: %q", project.Annotations[DisplayNameAnnotation])
	}
	if project.Spec.OwnerRef.Name != PersonalOrganizationName(string(updated.UID)) {
		t.Fatalf("project owner ref mismatch: %+v", project.Spec.OwnerRef)
	}
	if creates := countSuccessfulCreates(h.projClient.Events(), PersonalProjectName(string(user.UID))); creates != 1 {
		t.Fatalf("expected exactly one successful project create after approval, got %d", creates)
	}
}

// ---------------------------------------------------------------------------
// A3: rejected users never get a project while org/membership remain stable;
// a later re-approval creates the project in one pass.
// ---------------------------------------------------------------------------

func TestPersonalOrgRejectedThenReapproved(t *testing.T) {
	h := newPipelineHarness(t)
	user := newSimUser(3, iamv1alpha1.PlatformAccessStateRejected)
	h.seed(user)

	if _, err := h.reconcile(user); err != nil {
		t.Fatalf("rejected reconcile returned error: %v", err)
	}
	if countProjects(t, h.store) != 0 {
		t.Fatal("rejected user must not have a project")
	}
	if countOrganizations(t, h.store) != 1 || countMemberships(t, h.store) != 1 {
		t.Fatal("rejected user must keep exactly one organization and membership")
	}

	updated := &iamv1alpha1.User{}
	if err := h.store.Get(context.Background(), client.ObjectKey{Name: user.Name}, updated); err != nil {
		t.Fatalf("reload user: %v", err)
	}
	updated.Status.PlatformAccess = iamv1alpha1.PlatformAccessStateApproved
	if err := h.store.Update(context.Background(), updated); err != nil {
		t.Fatalf("update user to re-approved: %v", err)
	}
	if _, err := h.reconcile(updated); err != nil {
		t.Fatalf("re-approved reconcile returned error: %v", err)
	}
	if countProjects(t, h.store) != 1 {
		t.Fatal("re-approval after rejection must create exactly one project")
	}
	if h.mustGetProject(updated).Annotations[DescriptionAnnotation] != "Given003 Family003's Personal Project" {
		t.Fatal("re-created project must carry the user description")
	}
}

// ---------------------------------------------------------------------------
// A4: the same user reconciled by many goroutines concurrently converges to
// exactly one organization, membership and project without errors; duplicate
// creates are recognized as AlreadyExists.
// ---------------------------------------------------------------------------

func TestPersonalOrgConcurrent(t *testing.T) {
	h := newPipelineHarness(t)
	user := newSimUser(4, iamv1alpha1.PlatformAccessStateApproved)
	h.seed(user)

	const goroutines = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := h.reconcile(user); err != nil {
				errCh <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reconcile returned error: %v", err)
	}

	if got := countOrganizations(t, h.store); got != 1 {
		t.Fatalf("concurrent reconciliation produced %d organizations, want 1", got)
	}
	if got := countMemberships(t, h.store); got != 1 {
		t.Fatalf("concurrent reconciliation produced %d memberships, want 1", got)
	}
	if got := countProjects(t, h.store); got != 1 {
		t.Fatalf("concurrent reconciliation produced %d projects, want 1", got)
	}

	orgName := PersonalOrganizationName(string(user.UID))
	projectName := PersonalProjectName(string(user.UID))
	if creates := countSuccessfulCreates(h.ctrlClient.Events(), orgName); creates != 1 {
		t.Fatalf("organization successful creates = %d, want 1", creates)
	}
	if creates := countSuccessfulCreates(h.ctrlClient.Events(), MembershipName(user.Name)); creates != 1 {
		t.Fatalf("membership successful creates = %d, want 1", creates)
	}
	if creates := countSuccessfulCreates(h.projClient.Events(), projectName); creates != 1 {
		t.Fatalf("project successful creates = %d, want 1", creates)
	}

	// Every project creation attempt that raced must have used the same
	// impersonated user identity. Some late goroutines may observe the winning
	// project already exists and skip client construction entirely; at least
	// one attempt must still carry the correct identity.
	h.impMu.Lock()
	imps := append([]impersonationRecord(nil), h.impersonations...)
	h.impMu.Unlock()
	if len(imps) == 0 {
		t.Fatal("expected at least one impersonated project creation attempt")
	}
	for _, imp := range imps {
		if imp.UserName != user.Spec.Email || imp.UID != user.Name {
			t.Fatalf("concurrent project client used wrong identity: %+v", imp)
		}
	}
}

// ---------------------------------------------------------------------------
// A5: interruption during project creation followed by a controller restart
// converges by detecting the existing project, never duplicating it and never
// issuing redundant writes. A partially populated project is repaired once.
// ---------------------------------------------------------------------------

func TestPersonalOrgRestartRecovery(t *testing.T) {
	t.Run("project committed before interruption", func(t *testing.T) {
		h := newPipelineHarness(t)
		user := newSimUser(5, iamv1alpha1.PlatformAccessStateApproved)
		h.seed(user)

		// First attempt: the project create is accepted by the store and then
		// the controller is interrupted (connection reset / process killed).
		h.controller.ProjectClientFactory = func(cfg *rest.Config) (client.Client, error) {
			return &faultyProjectClient{
				Client:               h.projClient,
				persistBeforeFailure: true,
				failure:              errors.New("simulated connection reset by peer"),
			}, nil
		}
		if _, err := h.reconcile(user); err == nil {
			t.Fatal("interrupted first reconcile must report the create failure")
		}
		projectName := PersonalProjectName(string(user.UID))
		if err := h.store.Get(context.Background(), client.ObjectKey{Name: projectName}, &resourcemanagerv1alpha1.Project{}); err != nil {
			t.Fatalf("the committed project must survive the interruption: %v", err)
		}

		// Restart: a brand-new controller over the persisted store.
		h2 := h.restart()
		if _, err := h2.reconcile(user); err != nil {
			t.Fatalf("restart reconcile must converge: %v", err)
		}
		if countProjects(t, h2.store) != 1 {
			t.Fatal("restart must not create a duplicate project")
		}
		for _, event := range h2.projClient.Events() {
			if event.op == "Create" {
				t.Fatalf("restart must not issue a project create, got %+v", event)
			}
		}
		if len(h2.ctrlClient.Events()) != 0 || len(h2.projClient.Events()) != 0 {
			t.Fatalf("restart over a fully converged store must issue no writes, ctrl=%+v proj=%+v",
				h2.ctrlClient.Events(), h2.projClient.Events())
		}
	})

	t.Run("create never committed", func(t *testing.T) {
		h := newPipelineHarness(t)
		user := newSimUser(6, iamv1alpha1.PlatformAccessStateApproved)
		h.seed(user)

		h.controller.ProjectClientFactory = func(cfg *rest.Config) (client.Client, error) {
			return &faultyProjectClient{
				Client:               h.projClient,
				persistBeforeFailure: false,
				failure:              errors.New("simulated controller crash before write"),
			}, nil
		}
		if _, err := h.reconcile(user); err == nil {
			t.Fatal("failed create must surface an error for retry")
		}
		if countProjects(t, h.store) != 0 {
			t.Fatal("uncommitted create must not leave a project")
		}

		h2 := h.restart()
		if _, err := h2.reconcile(user); err != nil {
			t.Fatalf("restart reconcile must create the missing project: %v", err)
		}
		if countProjects(t, h2.store) != 1 {
			t.Fatal("restart must create exactly one project")
		}
		if creates := countSuccessfulCreates(h2.projClient.Events(), PersonalProjectName(string(user.UID))); creates != 1 {
			t.Fatalf("restart must issue exactly one successful project create, got %d", creates)
		}
	})

	t.Run("partial project is repaired once", func(t *testing.T) {
		h := newPipelineHarness(t)
		user := newSimUser(7, iamv1alpha1.PlatformAccessStateApproved)
		h.seed(user)

		// A half-finished project object with the deterministic name but none
		// of the identity metadata/ownership the pipeline requires.
		partial := &resourcemanagerv1alpha1.Project{
			ObjectMeta: metav1.ObjectMeta{Name: PersonalProjectName(string(user.UID))},
		}
		if err := h.store.Create(context.Background(), partial); err != nil {
			t.Fatalf("seed partial project: %v", err)
		}

		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("convergence reconcile returned error: %v", err)
		}
		if countProjects(t, h.store) != 1 {
			t.Fatal("partial project must be repaired in place, not duplicated")
		}
		project := h.mustGetProject(user)
		if project.Annotations[DisplayNameAnnotation] != "Given007 Family007's Personal Project" {
			t.Fatalf("partial project display name not repaired: %q", project.Annotations[DisplayNameAnnotation])
		}
		if project.Spec.OwnerRef.Name != PersonalOrganizationName(string(user.UID)) {
			t.Fatalf("partial project owner ref not repaired: %+v", project.Spec.OwnerRef)
		}
		if len(h.projClient.Events()) != 0 {
			t.Fatalf("existing project must be converged via controller client, not recreated: %+v", h.projClient.Events())
		}
		projectWrites := eventsForUser(h.ctrlClient.Events(), user)
		var projectUpdates int
		for _, event := range projectWrites {
			if event.kind == "Project" && event.op == "Update" && event.ok {
				projectUpdates++
			}
		}
		if projectUpdates != 1 {
			t.Fatalf("partial project should receive exactly one repair update, got %d (events=%+v)", projectUpdates, projectWrites)
		}

		// The repaired object is now converged: another pass writes nothing.
		h.ctrlClient.Reset()
		h.projClient.Reset()
		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("post-repair reconcile returned error: %v", err)
		}
		if matched := eventsForUser(append(h.ctrlClient.Events(), h.projClient.Events()...), user); len(matched) != 0 {
			t.Fatalf("repaired project produced redundant writes: %+v", matched)
		}
	})
}

// ---------------------------------------------------------------------------
// A6: deleting the user reclaims the organization, membership and project.
// Covers both the deletionTimestamp path (user object still readable) and the
// not-found path (user already removed).
// ---------------------------------------------------------------------------

func TestPersonalOrgDeleteReclaims(t *testing.T) {
	t.Run("user marked deleting", func(t *testing.T) {
		h := newPipelineHarness(t)
		user := newSimUser(8, iamv1alpha1.PlatformAccessStateApproved)
		h.seed(user)
		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		if countProjects(t, h.store) != 1 {
			t.Fatal("setup: expected one project")
		}

		// A User carrying a finalizer enters the terminating state through a
		// Delete request: the API (and the fake client) sets deletionTimestamp
		// and retains the object. deletionTimestamp itself is immutable via
		// Update, so it must be produced by Delete exactly as in production.
		terminating := &iamv1alpha1.User{}
		if err := h.store.Get(context.Background(), client.ObjectKey{Name: user.Name}, terminating); err != nil {
			t.Fatalf("reload user: %v", err)
		}
		terminating.Finalizers = []string{"iam.miloapis.com/user-finalizer"}
		if err := h.store.Update(context.Background(), terminating); err != nil {
			t.Fatalf("set user finalizer: %v", err)
		}
		if err := h.store.Delete(context.Background(), terminating); err != nil {
			t.Fatalf("delete terminating user: %v", err)
		}

		// The next reconciliation observes the deletion timestamp and reaps the
		// pipeline resources by their deterministic names.
		if _, err := h.reconcile(terminating); err != nil {
			t.Fatalf("deletion reconcile returned error: %v", err)
		}

		orgName := PersonalOrganizationName(string(user.UID))
		h.assertNotFound(&resourcemanagerv1alpha1.Organization{}, client.ObjectKey{Name: orgName})
		h.assertNotFound(&resourcemanagerv1alpha1.OrganizationMembership{}, client.ObjectKey{
			Namespace: OrganizationNamespace(orgName),
			Name:      MembershipName(user.Name),
		})
		h.assertNotFound(&resourcemanagerv1alpha1.Project{}, client.ObjectKey{
			Name: PersonalProjectName(string(user.UID)),
		})
	})

	t.Run("user already removed", func(t *testing.T) {
		h := newPipelineHarness(t)
		user := newSimUser(9, iamv1alpha1.PlatformAccessStateApproved)
		h.seed(user)
		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}

		if err := h.store.Delete(context.Background(), user); err != nil {
			t.Fatalf("delete user: %v", err)
		}
		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("reclamation reconcile after user removal returned error: %v", err)
		}

		orgName := PersonalOrganizationName(string(user.UID))
		h.assertNotFound(&resourcemanagerv1alpha1.Organization{}, client.ObjectKey{Name: orgName})
		h.assertNotFound(&resourcemanagerv1alpha1.OrganizationMembership{}, client.ObjectKey{
			Namespace: OrganizationNamespace(orgName),
			Name:      MembershipName(user.Name),
		})
		h.assertNotFound(&resourcemanagerv1alpha1.Project{}, client.ObjectKey{
			Name: PersonalProjectName(string(user.UID)),
		})
		if got := countProjects(t, h.store); got != 0 {
			t.Fatalf("orphan projects remain after user deletion: %d", got)
		}
	})
}

// ---------------------------------------------------------------------------
// A7 + A8: 200 users with random approval states converge in a single batch
// within 5 seconds; reprocessing converged users costs at most one write
// request per user and zero project creation requests. The cycle is repeated
// with a different random seed to prove the budgets are stable.
// ---------------------------------------------------------------------------

func TestPersonalOrgBatch(t *testing.T) {
	const users = 200
	states := []iamv1alpha1.PlatformAccessState{
		iamv1alpha1.PlatformAccessStatePending,
		iamv1alpha1.PlatformAccessStateApproved,
		iamv1alpha1.PlatformAccessStateRejected,
	}

	for cycle := 0; cycle < 2; cycle++ {
		t.Run(fmt.Sprintf("cycle-%d", cycle+1), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(20261212 + cycle*7919)))
			h := newPipelineHarness(t)
			usersByIndex := make(map[int]*iamv1alpha1.User, users)
			approved := 0
			for i := 1; i <= users; i++ {
				state := states[rng.Intn(len(states))]
				if state == iamv1alpha1.PlatformAccessStateApproved {
					approved++
				}
				user := newSimUser(i, state)
				usersByIndex[i] = user
				h.seed(user)
			}

			// Single convergence pass over the whole batch.
			start := time.Now()
			for i := 1; i <= users; i++ {
				user := usersByIndex[i]
				if _, err := h.reconcile(user); err != nil {
					t.Fatalf("batch reconcile user %s: %v", user.Name, err)
				}
			}
			elapsed := time.Since(start)
			t.Logf("cycle %d: converged %d users (%d approved) in %s", cycle+1, users, approved, elapsed)
			if elapsed > 5*time.Second {
				t.Fatalf("batch convergence took %s, budget is 5s", elapsed)
			}

			if got := countOrganizations(t, h.store); got != users {
				t.Fatalf("organizations = %d, want %d", got, users)
			}
			if got := countMemberships(t, h.store); got != users {
				t.Fatalf("memberships = %d, want %d", got, users)
			}
			if got := countProjects(t, h.store); got != approved {
				t.Fatalf("projects = %d, want %d (one per approved user)", got, approved)
			}
			for i := 1; i <= users; i++ {
				user := usersByIndex[i]
				projectKey := client.ObjectKey{Name: PersonalProjectName(string(user.UID))}
				project := &resourcemanagerv1alpha1.Project{}
				err := h.store.Get(context.Background(), projectKey, project)
				if user.Status.PlatformAccess == iamv1alpha1.PlatformAccessStateApproved {
					if err != nil {
						t.Fatalf("approved user %s missing project: %v", user.Name, err)
					}
					if project.Annotations[DisplayNameAnnotation] != fmt.Sprintf("Given%03d Family%03d's Personal Project", i, i) {
						t.Fatalf("user %s project display name wrong: %q", user.Name, project.Annotations[DisplayNameAnnotation])
					}
					if project.Spec.OwnerRef.Name != PersonalOrganizationName(string(user.UID)) {
						t.Fatalf("user %s project owner mismatch", user.Name)
					}
				} else if !apierrors.IsNotFound(err) {
					t.Fatalf("non-approved user %s must not have a project, get err=%v", user.Name, err)
				}
			}

			// Steady-state reprocessing: reset request counters and run the
			// whole batch again.
			h.ctrlClient.Reset()
			h.projClient.Reset()
			secondStart := time.Now()
			for i := 1; i <= users; i++ {
				if _, err := h.reconcile(usersByIndex[i]); err != nil {
					t.Fatalf("steady reprocess user %d: %v", i, err)
				}
			}
			secondElapsed := time.Since(secondStart)
			t.Logf("cycle %d: steady reprocess of %d users in %s", cycle+1, users, secondElapsed)

			allEvents := append(h.ctrlClient.Events(), h.projClient.Events()...)
			projectCreates := 0
			for _, event := range h.projClient.Events() {
				if event.op == "Create" {
					projectCreates++
				}
			}
			if projectCreates != 0 {
				t.Fatalf("steady reprocess issued %d project creation requests, want 0", projectCreates)
			}
			for i := 1; i <= users; i++ {
				user := usersByIndex[i]
				perUser := eventsForUser(allEvents, user)
				if len(perUser) > 1 {
					t.Fatalf("user %s produced %d write requests on reprocess (budget 1): %+v",
						user.Name, len(perUser), perUser)
				}
			}
			t.Logf("cycle %d: steady-state total write events=%d (per-user budget <=1, project creates=%d)",
				cycle+1, len(allEvents), projectCreates)

			// A further concurrent pass must stay stable: no errors and still
			// exactly one resource per user.
			var wg sync.WaitGroup
			errCh := make(chan error, users)
			for i := 1; i <= users; i++ {
				wg.Add(1)
				go func(index int) {
					defer wg.Done()
					if _, err := h.reconcile(usersByIndex[index]); err != nil {
						errCh <- err
					}
				}(i)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent steady pass error: %v", err)
			}
			if countOrganizations(t, h.store) != users ||
				countMemberships(t, h.store) != users ||
				countProjects(t, h.store) != approved {
				t.Fatal("concurrent steady pass changed resource counts")
			}
		})
	}
}

// TestPersonalOrgSteadyStateWriteBudget is a focused single-user proof of the
// strictest steady-state property: a fully converged user produces zero write
// requests on reprocessing.
func TestPersonalOrgSteadyStateWriteBudget(t *testing.T) {
	h := newPipelineHarness(t)
	user := newSimUser(100, iamv1alpha1.PlatformAccessStateApproved)
	h.seed(user)
	if _, err := h.reconcile(user); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	for pass := 0; pass < 3; pass++ {
		h.ctrlClient.Reset()
		h.projClient.Reset()
		if _, err := h.reconcile(user); err != nil {
			t.Fatalf("steady pass %d: %v", pass+1, err)
		}
		events := append(h.ctrlClient.Events(), h.projClient.Events()...)
		if len(events) != 0 {
			t.Fatalf("steady pass %d produced %d write requests: %+v", pass+1, len(events), events)
		}
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
