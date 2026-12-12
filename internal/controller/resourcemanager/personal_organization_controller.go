// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	resourcemanagerv1alpha1 "go.miloapis.com/milo/pkg/apis/resourcemanager/v1alpha1"
)

const (
	// DisplayNameAnnotation is the well-known annotation carrying a human
	// readable name for a Kubernetes resource.
	DisplayNameAnnotation = "kubernetes.io/display-name"
	// DescriptionAnnotation is the well-known annotation carrying a human
	// readable description for a Kubernetes resource.
	DescriptionAnnotation = "kubernetes.io/description"

	// personalOrgNamePrefix prefixes the deterministic name of the personal
	// organization owned by a user. The suffix is a stable hash of the user's
	// UID so the name is unique per user and survives controller restarts.
	personalOrgNamePrefix = "personal-org-"
	// personalProjectNamePrefix prefixes the deterministic name of the default
	// personal project. It shares the UID hash with the personal organization
	// so both resources can be derived from the user identity alone.
	personalProjectNamePrefix = "personal-project-"
	// membershipNamePrefix prefixes the name of the organization membership.
	membershipNamePrefix = "membership-"
	// organizationNamespacePrefix prefixes the namespace that backs an
	// organization's namespaced resources (including its memberships).
	organizationNamespacePrefix = "organization-"

	// parentContext*ExtraKey values are consumed by the project admission
	// webhook to bind the new project to the personal organization and to
	// create the ownership PolicyBinding for the impersonated user.
	parentNameExtraKey     = "iam.miloapis.com/parent-name"
	parentTypeExtraKey     = "iam.miloapis.com/parent-type"
	parentAPIGroupExtraKey = "iam.miloapis.com/parent-api-group"

	organizationKind = "Organization"
)

type PersonalOrganizationControllerConfig struct {
	// The name of the role to use when assigning owner permissions to the user
	// this organization is being created for. This role should be used to grant
	// the default set of permissions that should be granted to the user the
	// personal organization is being created.
	RoleName string `json:"roleName"`

	// The namespace the owner role exists in that will be assigned to the user
	// the organization is being created for.
	RoleNamespace string `json:"roleNamespace"`
}

// ProjectClientFactory builds the client used to create a personal project in
// the name of the approved user. Production leaves it nil and the controller
// builds an impersonated client from RestConfig. Tests inject a factory (for
// example one backed by the same fake client store) to exercise project
// creation without a real API server and to inspect the impersonation config.
type ProjectClientFactory func(impersonatedConfig *rest.Config) (client.Client, error)

// PersonalOrganizationController reconciles a User object and drives the
// personal-organization onboarding pipeline:
//
//  1. The personal Organization and the user's OrganizationMembership are
//     ensured for every user, regardless of their platform approval state.
//     Their names are derived deterministically from the user's unique
//     identifier, so repeated reconciliation and controller restarts converge
//     on the same objects.
//  2. Only an Approved user gets a default personal Project. The project
//     carries the user's display name and description, references the personal
//     organization as its owner and is created through a client impersonating
//     the user so admission webhooks bind ownership to the correct identity.
//  3. Pending, Rejected and Suspended users never get a project. A later
//     approval produces a User update event that re-enqueues the user and the
//     project is created in that single reconciliation (no fixed polling).
//  4. When a user is deleted (or disappears from the API), the controller
//     reaps the organization, membership and project. Owner references additionally
//     let Kubernetes garbage collection reclaim the resources along with the
//     user relationship.
//
// Every write is conditional on observed drift and every create tolerates
// AlreadyExists, which makes the pipeline safe under concurrent reconciliation
// of the same user and recoverable after an interruption mid-creation.
type PersonalOrganizationController struct {
	Client client.Client

	Config PersonalOrganizationControllerConfig

	// The scheme is used to set the controller reference on the personal
	// organization and project.
	Scheme *runtime.Scheme

	// RestConfig is used to create an impersonated client for project creation.
	RestConfig *rest.Config

	// ProjectClientFactory optionally overrides construction of the
	// impersonated project client. It is a test seam; production uses the
	// default client built from RestConfig.
	ProjectClientFactory ProjectClientFactory
}

// +kubebuilder:rbac:groups=iam.datumapis.com,resources=users,verbs=get;list;watch
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=organizations,verbs=create;get;list;update;patch;delete
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=organizationmemberships,verbs=create;get;list;update;patch;delete
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=projects,verbs=create;get;list;watch;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.3/pkg/reconcile
func (r *PersonalOrganizationController) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx).WithValues("user", req.NamespacedName.Name)

	// Get the user. A missing user means it was deleted; reap any resources
	// still carrying its identity instead of silently leaving orphans behind.
	user := &iamv1alpha1.User{}
	if err := r.Client.Get(ctx, req.NamespacedName, user); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("User no longer exists, reclaiming personal organization resources")
			if err := r.reapUserResourcesByName(ctx, req.Name); err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to reclaim resources for deleted user %q: %w", req.Name, err)
			}
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get user: %w", err)
	}

	// A user with a deletion timestamp is being removed. Reap the pipeline
	// resources by the deterministic names derived from its UID while the user
	// object is still available. Kubernetes garbage collection performs the
	// same cascade through the owner references; the explicit reap makes the
	// convergence deterministic (and is a no-op when GC already removed them).
	if !user.DeletionTimestamp.IsZero() {
		logger.Info("User is being deleted, reclaiming personal organization resources", "user", user.Name)
		if err := r.reapUserResources(ctx, user); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to reclaim resources for deleting user %q: %w", user.Name, err)
		}
		return ctrl.Result{}, nil
	}

	orgName := PersonalOrganizationName(string(user.UID))
	displayName := UserDisplayName(user)
	personalName := fmt.Sprintf("%s's Personal Org", displayName)

	// Stage 1: the personal organization exists for every registered user,
	// independent of approval state.
	org := &resourcemanagerv1alpha1.Organization{
		ObjectMeta: metav1.ObjectMeta{Name: orgName},
	}
	_, err := ensureObject(ctx, r.Client, org, func() error {
		// TODO: Remove once portal uses the description annotation.
		metav1.SetMetaDataAnnotation(&org.ObjectMeta, DisplayNameAnnotation, personalName)
		metav1.SetMetaDataAnnotation(&org.ObjectMeta, DescriptionAnnotation, personalName)
		if err := controllerutil.SetControllerReference(user, org, r.Scheme); err != nil {
			return fmt.Errorf("failed to set controller reference on organization: %w", err)
		}
		org.Spec.Type = resourcemanagerv1alpha1.OrganizationTypePersonal //nolint:staticcheck // legacy personal type is still required
		return nil
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to ensure personal organization %q: %w", orgName, err)
	}

	// Stage 2: the membership binds the user to the personal organization with
	// the configured owner role. It is stable across approval transitions.
	membership := &resourcemanagerv1alpha1.OrganizationMembership{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MembershipName(user.Name),
			Namespace: OrganizationNamespace(orgName),
		},
	}
	_, err = ensureObject(ctx, r.Client, membership, func() error {
		membership.Spec = resourcemanagerv1alpha1.OrganizationMembershipSpec{
			OrganizationRef: resourcemanagerv1alpha1.OrganizationReference{Name: orgName},
			UserRef:         resourcemanagerv1alpha1.MemberReference{Name: user.Name},
			Roles: []resourcemanagerv1alpha1.RoleReference{
				{Name: r.Config.RoleName, Namespace: r.Config.RoleNamespace},
			},
		}
		return nil
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to ensure organization membership %q: %w", membership.Name, err)
	}

	// Stage 3: the default personal project is created only after the user is
	// approved. Every other access state (including Pending while approval is
	// still undecided and Rejected) leaves no project behind. A transition to
	// Approved updates the User and delivers a fresh reconcile event, so the
	// project is created in the next processing pass without a fixed poll.
	if user.Status.PlatformAccess != iamv1alpha1.PlatformAccessStateApproved {
		logger.Info("User platform access is not approved, skipping personal project",
			"state", user.Status.PlatformAccess, "userState", user.Status.State)
		return ctrl.Result{}, nil
	}

	if err := r.ensurePersonalProject(ctx, user, org, displayName); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to ensure personal project for user %q: %w", user.Name, err)
	}

	logger.Info("Personal organization pipeline converged",
		"organization", orgName, "membership", membership.Name, "project", PersonalProjectName(string(user.UID)))
	return ctrl.Result{}, nil
}

// ensurePersonalProject makes the deterministic personal project exist with
// the user's display name/description and the correct organization ownership.
//
// The existence check uses the controller's own client because the impersonated
// user only has organization-scoped permissions and cannot GET cluster-scoped
// projects. Creation itself goes through the impersonated client so admission
// webhooks observe the real user identity and bind the ownership PolicyBinding
// to that person. If the project already exists (a racing reconciler, a prior
// attempt whose create succeeded before an interruption, or an older controller
// version), the observed object is converged to the desired metadata/owner
// state with at most one conditional patch.
func (r *PersonalOrganizationController) ensurePersonalProject(
	ctx context.Context,
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
	displayName string,
) error {
	logger := logf.FromContext(ctx)
	projectName := PersonalProjectName(string(user.UID))
	desiredDescription := fmt.Sprintf("%s's Personal Project", displayName)

	applyDesired := func(project *resourcemanagerv1alpha1.Project) error {
		project.Name = projectName
		metav1.SetMetaDataAnnotation(&project.ObjectMeta, DisplayNameAnnotation, desiredDescription)
		metav1.SetMetaDataAnnotation(&project.ObjectMeta, DescriptionAnnotation, desiredDescription)
		project.Spec.OwnerRef = resourcemanagerv1alpha1.OwnerReference{
			Kind: organizationKind,
			Name: org.Name,
		}
		// Metadata owner reference lets Kubernetes garbage collection remove the
		// project together with the personal organization (and hence the user).
		if err := controllerutil.SetControllerReference(org, project, r.Scheme); err != nil {
			return fmt.Errorf("failed to set controller reference on project: %w", err)
		}
		return nil
	}

	current := &resourcemanagerv1alpha1.Project{}
	err := r.Client.Get(ctx, client.ObjectKey{Name: projectName}, current)
	switch {
	case err == nil:
		_, err := convergeObject(ctx, r.Client, current, func() error {
			return applyDesired(current)
		}, "personal project", projectName)
		return err
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("failed to check for existing personal project: %w", err)
	}

	// The project does not exist: create it as the approved user so the
	// project webhook sees the correct identity and parent context.
	project := &resourcemanagerv1alpha1.Project{}
	if err := applyDesired(project); err != nil {
		return err
	}

	impersonatedConfig := personalProjectImpersonationConfig(r.RestConfig, user, org.Name)
	projectClient, err := r.newProjectClient(impersonatedConfig)
	if err != nil {
		return fmt.Errorf("failed to create impersonated client: %w", err)
	}

	logger.Info("Creating personal project as user", "project", projectName, "user", user.Spec.Email)
	createErr := projectClient.Create(ctx, project)
	if createErr == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(createErr) {
		return fmt.Errorf("failed to create personal project: %w", createErr)
	}

	// Another reconciler (or a previous attempt after an interruption) already
	// created the project. Reload it and converge any drift instead of
	// treating the duplicate as a failure or issuing another create.
	logger.Info("Personal project already exists, converging existing object", "project", projectName)
	existing := &resourcemanagerv1alpha1.Project{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: projectName}, existing); err != nil {
		return fmt.Errorf("failed to reload existing personal project: %w", err)
	}
	_, err = convergeObject(ctx, r.Client, existing, func() error {
		return applyDesired(existing)
	}, "personal project", projectName)
	return err
}

// reapUserResources deletes the personal organization, membership and project
// deterministically derived from a still-available User object. Missing objects
// are treated as success so the operation is idempotent across restarts and
// races with Kubernetes garbage collection.
func (r *PersonalOrganizationController) reapUserResources(ctx context.Context, user *iamv1alpha1.User) error {
	orgName := PersonalOrganizationName(string(user.UID))
	if err := deleteObjectIfExists(ctx, r.Client, &resourcemanagerv1alpha1.Organization{
		ObjectMeta: metav1.ObjectMeta{Name: orgName},
	}); err != nil {
		return fmt.Errorf("delete organization %q: %w", orgName, err)
	}

	membership := &resourcemanagerv1alpha1.OrganizationMembership{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MembershipName(user.Name),
			Namespace: OrganizationNamespace(orgName),
		},
	}
	if err := deleteObjectIfExists(ctx, r.Client, membership); err != nil {
		return fmt.Errorf("delete membership %q: %w", membership.Name, err)
	}

	projectName := PersonalProjectName(string(user.UID))
	if err := deleteObjectIfExists(ctx, r.Client, &resourcemanagerv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: projectName},
	}); err != nil {
		return fmt.Errorf("delete project %q: %w", projectName, err)
	}
	return nil
}

// reapUserResourcesByName reaps resources for a User that can no longer be
// fetched. The UID-derived names cannot be recomputed from the user name, so
// the owned organization is located through its controller owner reference and
// the membership/project through their references to that organization.
func (r *PersonalOrganizationController) reapUserResourcesByName(ctx context.Context, userName string) error {
	orgList := &resourcemanagerv1alpha1.OrganizationList{}
	if err := r.Client.List(ctx, orgList); err != nil {
		return fmt.Errorf("list organizations for reclamation: %w", err)
	}

	var orgName string
	for i := range orgList.Items {
		org := &orgList.Items[i]
		if hasControllerOwnerNamed(org.OwnerReferences, iamv1alpha1.SchemeGroupVersion.WithKind("User").Kind, userName) {
			orgName = org.Name
			if err := deleteObjectIfExists(ctx, r.Client, org); err != nil {
				return fmt.Errorf("delete organization %q: %w", org.Name, err)
			}
			break
		}
	}

	// Memberships reference the user directly; remove every membership bound
	// to the deleted user even if the organization lookup did not match.
	membershipList := &resourcemanagerv1alpha1.OrganizationMembershipList{}
	if err := r.Client.List(ctx, membershipList); err != nil {
		return fmt.Errorf("list memberships for reclamation: %w", err)
	}
	for i := range membershipList.Items {
		membership := &membershipList.Items[i]
		if membership.Spec.UserRef.Name == userName {
			if err := deleteObjectIfExists(ctx, r.Client, membership); err != nil {
				return fmt.Errorf("delete membership %q: %w", membership.Name, err)
			}
		}
	}

	// Projects reference their personal organization either through
	// spec.ownerRef or through a controller owner reference.
	projectList := &resourcemanagerv1alpha1.ProjectList{}
	if err := r.Client.List(ctx, projectList); err != nil {
		return fmt.Errorf("list projects for reclamation: %w", err)
	}
	for i := range projectList.Items {
		project := &projectList.Items[i]
		if orgName != "" && (project.Spec.OwnerRef.Name == orgName ||
			hasControllerOwnerNamed(project.OwnerReferences, organizationKind, orgName)) {
			if err := deleteObjectIfExists(ctx, r.Client, project); err != nil {
				return fmt.Errorf("delete project %q: %w", project.Name, err)
			}
		}
	}
	return nil
}

// newProjectClient builds the client used for impersonated project creation.
func (r *PersonalOrganizationController) newProjectClient(cfg *rest.Config) (client.Client, error) {
	if r.ProjectClientFactory != nil {
		return r.ProjectClientFactory(cfg)
	}
	return client.New(cfg, client.Options{Scheme: r.Scheme})
}

// SetupWithManager sets up the controller with the Manager.
func (r *PersonalOrganizationController) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&iamv1alpha1.User{}).
		Named("personal-organization").
		Complete(r)
}

// PersonalOrganizationName returns the stable cluster-wide name of the personal
// organization for a user identified by the given UID.
func PersonalOrganizationName(userUID string) string {
	return personalOrgNamePrefix + hashPersonalOrgName(userUID)
}

// PersonalProjectName returns the stable cluster-wide name of the default
// personal project for a user identified by the given UID.
func PersonalProjectName(userUID string) string {
	return personalProjectNamePrefix + hashPersonalOrgName(userUID)
}

// MembershipName returns the name of the membership object binding a user
// (identified by their User resource name) to their personal organization.
func MembershipName(userName string) string {
	return membershipNamePrefix + userName
}

// OrganizationNamespace returns the namespace that contains an organization's
// namespaced resources, including its memberships.
func OrganizationNamespace(orgName string) string {
	return organizationNamespacePrefix + orgName
}

// UserDisplayName returns the best human-readable name for a user from their
// given/family names, falling back to the email local part and finally the
// User resource name.
func UserDisplayName(user *iamv1alpha1.User) string {
	if name := strings.TrimSpace(strings.TrimSpace(user.Spec.GivenName) + " " + strings.TrimSpace(user.Spec.FamilyName)); name != "" {
		return name
	}
	if email := strings.TrimSpace(user.Spec.Email); email != "" {
		if local, _, found := strings.Cut(email, "@"); found && strings.TrimSpace(local) != "" {
			return strings.TrimSpace(local)
		}
		return email
	}
	return user.Name
}

// personalProjectImpersonationConfig builds a rest.Config that impersonates
// the approved user and carries the parent organization context required by the
// project admission webhook.
func personalProjectImpersonationConfig(base *rest.Config, user *iamv1alpha1.User, orgName string) *rest.Config {
	cfg := rest.CopyConfig(base)
	cfg.Impersonate = rest.ImpersonationConfig{
		UserName: user.Spec.Email,
		UID:      user.Name,
		Groups:   []string{"system:authenticated"},
		Extra: map[string][]string{
			parentNameExtraKey:     {orgName},
			parentTypeExtraKey:     {organizationKind},
			parentAPIGroupExtraKey: {resourcemanagerv1alpha1.GroupVersion.Group},
		},
	}
	return cfg
}

// ensureObject fetches obj and converges it to the state produced by mutate.
// It is concurrency-safe for concurrent reconciliations of the same key: a
// Create lost to a racing reconciler is recognized as AlreadyExists and the
// winning object is reloaded and converged. When the stored object already
// equals the desired state no write request is issued, which keeps steady-state
// reconciliation cheap.
func ensureObject(
	ctx context.Context,
	c client.Client,
	obj client.Object,
	mutate func() error,
) (controllerutil.OperationResult, error) {
	key := client.ObjectKeyFromObject(obj)
	if err := c.Get(ctx, key, obj); err != nil {
		if !apierrors.IsNotFound(err) {
			return controllerutil.OperationResultNone, err
		}
		if mutate != nil {
			if err := mutate(); err != nil {
				return controllerutil.OperationResultNone, err
			}
		}
		if err := c.Create(ctx, obj); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return controllerutil.OperationResultNone, err
			}
			// A concurrent reconciler (or a previous attempt) created the
			// object first; reload its stored state and converge below.
			if err := c.Get(ctx, key, obj); err != nil {
				return controllerutil.OperationResultNone, err
			}
		} else {
			return controllerutil.OperationResultCreated, nil
		}
	}
	return convergeObject(ctx, c, obj, mutate, "resource", key.String())
}

// convergeObject applies mutate to an already-fetched object and issues an
// update only when the mutation actually changed the stored object.
func convergeObject(
	ctx context.Context,
	c client.Client,
	obj client.Object,
	mutate func() error,
	description string,
	name string,
) (controllerutil.OperationResult, error) {
	base := obj.DeepCopyObject().(client.Object)
	if mutate != nil {
		if err := mutate(); err != nil {
			return controllerutil.OperationResultNone, err
		}
	}
	if equality.Semantic.DeepEqual(base, obj) {
		return controllerutil.OperationResultNone, nil
	}
	if err := c.Update(ctx, obj); err != nil {
		return controllerutil.OperationResultNone, fmt.Errorf("update %s %q: %w", description, name, err)
	}
	return controllerutil.OperationResultUpdated, nil
}

// deleteObjectIfExists deletes obj, treating a missing object as success so
// reclamation is idempotent.
func deleteObjectIfExists(ctx context.Context, c client.Client, obj client.Object) error {
	if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// hasControllerOwnerNamed reports whether ownerReferences contains a
// controller owner of the given kind and name.
func hasControllerOwnerNamed(refs []metav1.OwnerReference, kind, name string) bool {
	for i := range refs {
		ref := &refs[i]
		if ref.Controller != nil && *ref.Controller && ref.Kind == kind && ref.Name == name {
			return true
		}
	}
	return false
}

func hashPersonalOrgName(name string) string {
	hasher := fnv.New32a()
	//revive:disable-next-line:unhandled-error a
	hasher.Write([]byte(name))

	return hex.EncodeToString(hasher.Sum(nil))
}
