package resources

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/SAP/terraform-provider-scc/internal/api"
	apiobjects "github.com/SAP/terraform-provider-scc/internal/api/apiObjects"
	"github.com/SAP/terraform-provider-scc/internal/api/endpoints"
	"github.com/SAP/terraform-provider-scc/scc/provider/helpers"
	"github.com/SAP/terraform-provider-scc/scc/provider/model"
	"github.com/SAP/terraform-provider-scc/scc/provider/sysmap"
	"github.com/SAP/terraform-provider-scc/validation/systemMapping"
	"github.com/SAP/terraform-provider-scc/validation/uuidvalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/listvalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/identityschema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

const (
	actionCreate = "Create"
	actionUpdate = "Update"
)

// importVirtualHostRegexp validates the virtual_host identity field in
// ImportState. The virtual_port token is validated with the shared,
// protocol-aware systemMapping.ImportPortCheck so that import accepts the same
// syntax as the schema validator (numeric range, sapgwXX/sapgwXXs and
// sapmsSID with reserved SIDs rejected) even though no protocol is part of
// the import identifier.
var importVirtualHostRegexp = regexp.MustCompile(`^[a-z0-9.-]+$`)

var _ resource.Resource = &SystemMappingResource{}

func NewSystemMappingResource() resource.Resource {
	return &SystemMappingResource{}
}

type SystemMappingResource struct {
	Client *api.RestApiClient
}

type systemMappingResourceIdentityModel struct {
	Subaccount  types.String `tfsdk:"subaccount"`
	RegionHost  types.String `tfsdk:"region_host"`
	VirtualHost types.String `tfsdk:"virtual_host"`
	VirtualPort types.String `tfsdk:"virtual_port"`
}

func (r *SystemMappingResource) Metadata(ctx context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_system_mapping"
}

func (r *SystemMappingResource) Schema(ctx context.Context, req resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		MarkdownDescription: `Cloud Connector System Mapping Resource.

__Tips:__
* You must be assigned to the following roles:
	* Administrator
	* Subaccount Administrator

__Operational notes:__
* The provider retries transient Cloud Connector errors (HTTP 429/5xx and
  connection resets) with a bounded attempt count and a 30-second per-call
  budget, and retries the SCC mutation lock (ConcurrentModificationException).
* Create is convergent: when a mapping already exists on the server (for
  example after a failed batch left records behind, or when two imports run
  concurrently), the existing record is read back and adopted instead of
  failing with a conflict. Delete treats HTTP 404 as already deleted.
* This makes bulk imports safe to re-run with the default Terraform
  parallelism; explicit -parallelism=1 or depends_on serialization is no
  longer required for correctness, though it still reduces lock contention.

__Further documentation:__
<https://help.sap.com/docs/connectivity/sap-btp-connectivity-cf/system-mappings>`,
		Attributes: map[string]schema.Attribute{
			"region_host": schema.StringAttribute{
				MarkdownDescription: "Region Host Name.",
				Required:            true,
			},
			"subaccount": schema.StringAttribute{
				MarkdownDescription: "The ID of the subaccount.",
				Required:            true,
				Validators: []validator.String{
					uuidvalidator.ValidUUID(),
				},
			},
			"virtual_host": schema.StringAttribute{
				MarkdownDescription: `Virtual host used on the cloud side.
				Cannot be updated after creation (changing it requires a resource replacement).
				Host names with underscore ('_') may cause problems. We recommend refraining from using underscore in host names.
				
Note: In the UI, this attribute may appear with different names depending on the protocol used:
* **HTTP(S), TCP, LDAP** → "Virtual Host"
* **RFC** → "Virtual Message Server/ Virtual Application Server"`,
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
					stringplanmodifier.RequiresReplace(),
				},
				Validators: []validator.String{
					stringvalidator.RegexMatches(
						regexp.MustCompile(`^[a-z0-9.-]+$`),
						"must contain only lowercase letters, numbers, dots, and dashes (no underscores recommended)",
					),
				},
			},
			"virtual_port": schema.StringAttribute{
				MarkdownDescription: `Port on the cloud (virtual) side.  
Cannot be updated after creation (changing this value requires resource replacement).

__UI Note:__ This attribute appears under different names depending on the protocol:
* **HTTP(S), TCP, LDAP** → "Virtual Port"
* **RFC** → "Virtual Instance Number/ Virtual System ID"

__Allowed formats:__
* **Numeric (1–65535)** → for HTTP(S), TCP/TCPS, LDAP/LDAPS
* **sapmsSID** → for RFC with load balancing
* **sapgwXX** → for RFC without load balancing
* **sapgwXXs** → for Secure RFC without load balancing`,
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
					stringplanmodifier.RequiresReplace(),
				},
				Validators: []validator.String{
					systemMapping.ValidatePort(),
				},
			},
			"internal_host": schema.StringAttribute{
				MarkdownDescription: `Host on the on-premise side.
				Host names with underscore ('_') may cause problems. We recommend refraining from using underscore in host names.
Note: In the UI, this attribute may appear with different names depending on the protocol used:
* **HTTP(S), TCP, LDAP** → "Internal Host"
* **RFC** → "Message Server/ Application Server"`,
				Required: true,
				Validators: []validator.String{
					stringvalidator.RegexMatches(
						regexp.MustCompile(`^[a-z0-9.-]+$`),
						"must contain only lowercase letters, numbers, dots, and dashes (no underscores recommended)",
					),
				},
			},
			"internal_port": schema.StringAttribute{
				MarkdownDescription: `Port on the on-premise side.
__UI Note:__ This field may appear under different names in the Cloud Connector UI depending on the protocol:
* **HTTP(S), TCP, LDAP** → "Internal Port / Port Range"
* **RFC** → "System ID / Instance Number"
				
				
__Allowed formats:__
* **Numeric (1–65535)** → for HTTP(S), TCP/TCPS, LDAP/LDAPS
* **sapmsSID** → for RFC with load balancing
* **sapgwXX** → for RFC without load balancing
* **sapgwXXs** → for Secure RFC without load balancing`,

				Required: true,
				Validators: []validator.String{
					systemMapping.ValidatePort(),
				},
			},
			"creation_date": schema.StringAttribute{
				MarkdownDescription: "Date of creation of system mapping.",
				Computed:            true,
			},
			"protocol": schema.StringAttribute{
				MarkdownDescription: "Protocol used when sending requests and receiving responses, which must be one of the following values:" +
					helpers.GetFormattedValueAsTableRow("protocol", "description") +
					helpers.GetFormattedValueAsTableRow("---", "---") +
					helpers.GetFormattedValueAsTableRow("HTTP", "HTTP protocol") +
					helpers.GetFormattedValueAsTableRow("HTTPS", "Secure HTTP protocol") +
					helpers.GetFormattedValueAsTableRow("RFC", "Remote Function Call protocol") +
					helpers.GetFormattedValueAsTableRow("RFCS", "Secure RFC protocol") +
					helpers.GetFormattedValueAsTableRow("RFCWS", "Websocket RFC protocol") +
					helpers.GetFormattedValueAsTableRow("LDAP", "Lightweight Directory Access Protocol") +
					helpers.GetFormattedValueAsTableRow("LDAPS", "Secure LDAP") +
					helpers.GetFormattedValueAsTableRow("TCP", "Transmission Control Protocol") +
					helpers.GetFormattedValueAsTableRow("TCPS", "Secure TCP"),
				Required: true,
				Validators: []validator.String{
					stringvalidator.OneOf("HTTP", "HTTPS", "RFC", "RFCS", "RFCWS", "LDAP", "LDAPS", "TCP", "TCPS"),
					systemMapping.ValidateProtocolBackend(),
				},
			},
			"backend_type": schema.StringAttribute{
				MarkdownDescription: "Type of the backend system. Valid values are:" +
					helpers.GetFormattedValueAsTableRow("backend", "description") +
					helpers.GetFormattedValueAsTableRow("---", "---") +
					helpers.GetFormattedValueAsTableRow("abapSys", "ABAP System") +
					helpers.GetFormattedValueAsTableRow("hana", "SAP HANA") +
					helpers.GetFormattedValueAsTableRow("applServerJava", "SAP Application Server Java") +
					helpers.GetFormattedValueAsTableRow("netweaverCE", "SAP Composition Environment") +
					helpers.GetFormattedValueAsTableRow("BC", "SAP Business Connector") +
					helpers.GetFormattedValueAsTableRow("PI", "SAP Process Integration") +
					helpers.GetFormattedValueAsTableRow("netweaverGW", "SAP Gateway") +
					helpers.GetFormattedValueAsTableRow("otherSAPsys", "Other SAP System") +
					helpers.GetFormattedValueAsTableRow("nonSAPsys", "Non-SAP System"),
				Required: true,
				Validators: []validator.String{
					stringvalidator.OneOf(
						"abapSys",
						"hana",
						"applServerJava",
						"netweaverCE",
						"BC",
						"PI",
						"netweaverGW",
						"otherSAPsys",
						"nonSAPsys",
					),
				},
			},
			"authentication_mode": schema.StringAttribute{
				MarkdownDescription: "Authentication mode to be used on the backend side, which must be one of the following:" +
					helpers.GetFormattedValueAsTableRow("authentication mode", "description") +
					helpers.GetFormattedValueAsTableRow("---", "---") +
					helpers.GetFormattedValueAsTableRow("NONE", "No authentication") +
					helpers.GetFormattedValueAsTableRow("NONE_RESTRICTED", "No authentication; system certificate will never be sent") +
					helpers.GetFormattedValueAsTableRow("X509_GENERAL", "X.509 certificate-based authentication, system certificate may be sent") +
					helpers.GetFormattedValueAsTableRow("X509_RESTRICTED", "X.509 certificate-based authentication, system certificate never sent") +
					helpers.GetFormattedValueAsTableRow("KERBEROS", "Kerberos-based authentication") +
					"The authentication modes NONE_RESTRICTED and X509_RESTRICTED prevent the Cloud Connector from sending the system certificate in any case, whereas NONE and X509_GENERAL will send the system certificate if the circumstances allow it.",
				Optional: true,
				Computed: true,
				Validators: []validator.String{
					stringvalidator.OneOf("NONE", "NONE_RESTRICTED", "X509_GENERAL", "X509_RESTRICTED", "KERBEROS"),
					systemMapping.ValidateAuthenticationMode(),
				},
			},
			"host_in_header": schema.StringAttribute{
				MarkdownDescription: "Policy for setting the host in the response header. This property is applicable to HTTP(S) protocols only. If set, it must be one of the following strings:" +
					helpers.GetFormattedValueAsTableRow("policy", "description") +
					helpers.GetFormattedValueAsTableRow("---", "---") +
					helpers.GetFormattedValueAsTableRow("internal/INTERNAL", "Use internal (local) host for HTTP headers") +
					helpers.GetFormattedValueAsTableRow("virtual/VIRTUAL", "Use virtual host (default) for HTTP headers") + "The default is virtual.",
				Optional: true,
				Computed: true,
				Validators: []validator.String{
					stringvalidator.OneOf("internal", "INTERNAL", "virtual", "VIRTUAL"),
					systemMapping.ValidateProtocolString([]string{"HTTP", "HTTPS"}),
				},
			},
			"sid": schema.StringAttribute{
				MarkdownDescription: "The ID of the system.",
				Computed:            true,
				Optional:            true,
			},
			"total_resources_count": schema.Int64Attribute{
				MarkdownDescription: "The total number of resources.",
				Computed:            true,
			},
			"enabled_resources_count": schema.Int64Attribute{
				MarkdownDescription: "The number of enabled resources.",
				Computed:            true,
			},
			"description": schema.StringAttribute{
				MarkdownDescription: "Description for the system mapping.",
				Computed:            true,
				Optional:            true,
			},
			"sap_router": schema.StringAttribute{
				MarkdownDescription: `SAP router string (only applicable if an SAP router is used). Only applicable for RFC-based communication.
__Format rules:__
* Sequence of hops separated by */H/* and */S/*
* Each hop must contain a host and a port
* Host can be a hostname, FQDN, or IPv4
* Port must be numeric (0–65535)`,
				Computed: true,
				Optional: true,
				Validators: []validator.String{
					stringvalidator.RegexMatches(
						regexp.MustCompile(`^(?:/H/([a-zA-Z0-9.-]+|(?:\d{1,3}\.){3}\d{1,3})/S/[0-9]{1,5})+$`),
						"must be a valid SAProuter string like /H/host/S/3299 or /H/host1/S/3299/H/host2/S/3299",
					),
					systemMapping.ValidateProtocolString([]string{"RFC", "RFCS"}),
				},
			},
			"snc_partner_name": schema.StringAttribute{
				MarkdownDescription: "Distinguished name of the SNC partner in the format 'p:<Distinguished_Name>' (RFCS only).",
				Computed:            true,
				Optional:            true,
				Validators: []validator.String{
					stringvalidator.RegexMatches(regexp.MustCompile(`^p:.+`), "snc_partner_name must match syntax: 'p:<Distinguished_Name>'"),
					systemMapping.ValidateProtocolString([]string{"RFCS"}),
				},
			},
			"allowed_clients": schema.ListAttribute{
				MarkdownDescription: "List of allowed SAP clients (3 characters each). Only applicable for RFC-based communication.",
				ElementType:         types.StringType,
				Computed:            true,
				Optional:            true,
				Validators: []validator.List{
					listvalidator.ValueStringsAre(
						stringvalidator.LengthBetween(3, 3),
					),
					systemMapping.ValidateProtocolList([]string{"RFC", "RFCS", "RFCWS"}),
				},
			},
			"blacklisted_users": schema.ListNestedAttribute{
				Optional:            true,
				Computed:            true,
				MarkdownDescription: "List of users that are not allowed to execute the call, even if the client is listed under allowed clients. If not specified, no users are blacklisted. Only applicable for RFC-based communication.",
				NestedObject: schema.NestedAttributeObject{
					Attributes: map[string]schema.Attribute{
						"client": schema.StringAttribute{
							MarkdownDescription: "Client ID of the user (3 characters).",
							Required:            true,
							Validators: []validator.String{
								stringvalidator.LengthBetween(3, 3),
							},
						},
						"user": schema.StringAttribute{
							MarkdownDescription: "User ID of the user.",
							Required:            true,
						},
					},
				},
				Validators: []validator.List{
					systemMapping.ValidateProtocolList([]string{"RFC", "RFCS", "RFCWS"}),
				},
			},
		},
	}
}

func (rs *SystemMappingResource) IdentitySchema(_ context.Context, _ resource.IdentitySchemaRequest, resp *resource.IdentitySchemaResponse) {
	resp.IdentitySchema = identityschema.Schema{
		Attributes: map[string]identityschema.Attribute{
			"subaccount": identityschema.StringAttribute{
				RequiredForImport: true,
			},
			"region_host": identityschema.StringAttribute{
				RequiredForImport: true,
			},
			"virtual_host": identityschema.StringAttribute{
				RequiredForImport: true,
			},
			"virtual_port": identityschema.StringAttribute{
				RequiredForImport: true,
			},
		},
	}
}

func (r *SystemMappingResource) Configure(ctx context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}

	client, ok := req.ProviderData.(*api.RestApiClient)

	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected Resource Configure Type",
			fmt.Sprintf("Expected *api.RestApiClient, got: %T. Please report this issue to the provider developers.", req.ProviderData),
		)

		return
	}

	r.Client = client
}

func (r *SystemMappingResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan model.SystemMappingConfig
	diags := req.Plan.Get(ctx, &plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	regionHost := plan.RegionHost.ValueString()
	subaccount := plan.Subaccount.ValueString()
	virtualHost := plan.VirtualHost.ValueString()
	virtualPort := plan.VirtualPort.ValueString()

	planBody := buildSystemMappingBody(ctx, actionCreate, plan)

	// Create is convergent and retry-aware: transient 5xx/connection resets
	// and SCC lock contention are retried with a bounded budget; a mapping that
	// already exists (partial-success re-run or a concurrent import) is read
	// back and adopted instead of failing with a conflict.
	syncer := sysmap.NewSyncer(r.Client)
	result, apiErr := syncer.CreateOrAdopt(ctx, sysmap.Mapping{
		Key: sysmap.Key{
			RegionHost:  regionHost,
			Subaccount:  subaccount,
			VirtualHost: virtualHost,
			VirtualPort: virtualPort,
		},
		Body: planBody,
	})
	if apiErr != nil {
		resp.Diagnostics.AddError("Error creating cloud connector system mapping", apiErr.Error())
		return
	}

	responseModel, diags := model.SystemMappingValueFrom(ctx, plan, result.Mapping)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	diags = resp.State.Set(ctx, responseModel)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	identity := systemMappingResourceIdentityModel{
		Subaccount:  plan.Subaccount,
		RegionHost:  plan.RegionHost,
		VirtualHost: plan.VirtualHost,
		VirtualPort: plan.VirtualPort,
	}

	diags = resp.Identity.Set(ctx, identity)
	resp.Diagnostics.Append(diags...)
}

func (r *SystemMappingResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state model.SystemMappingConfig
	var respObj apiobjects.SystemMapping
	diags := req.State.Get(ctx, &state)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	regionHost := state.RegionHost.ValueString()
	subaccount := state.Subaccount.ValueString()
	virtualHost := state.VirtualHost.ValueString()
	virtualPort := state.VirtualPort.ValueString()
	endpoint := endpoints.GetSystemMappingEndpoint(regionHost, subaccount, virtualHost, virtualPort)

	diags = helpers.RequestAndUnmarshal(r.Client, &respObj, "GET", endpoint, nil, true)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	responseModel, diags := model.SystemMappingValueFrom(ctx, state, respObj)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	diags = resp.State.Set(ctx, &responseModel)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	identity := systemMappingResourceIdentityModel{
		Subaccount:  state.Subaccount,
		RegionHost:  state.RegionHost,
		VirtualHost: state.VirtualHost,
		VirtualPort: state.VirtualPort,
	}

	diags = resp.Identity.Set(ctx, identity)
	resp.Diagnostics.Append(diags...)
}

func (r *SystemMappingResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state model.SystemMappingConfig
	diags := req.Plan.Get(ctx, &plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	diags = req.State.Get(ctx, &state)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	regionHost := plan.RegionHost.ValueString()
	subaccount := plan.Subaccount.ValueString()
	virtualHost := plan.VirtualHost.ValueString()
	virtualPort := plan.VirtualPort.ValueString()

	if (regionHost != state.RegionHost.ValueString()) ||
		(subaccount != state.Subaccount.ValueString()) ||
		(virtualHost != state.VirtualHost.ValueString()) ||
		(virtualPort != state.VirtualPort.ValueString()) {
		resp.Diagnostics.AddError("Error updating the cloud connector system mapping", "Failed to update the cloud connector system mapping due to mismatched configuration values.")
		return
	}

	planBody := buildSystemMappingBody(ctx, actionUpdate, plan)

	// Update retries transient server errors and SCC lock contention with the
	// same bounded policy as Create.
	syncer := sysmap.NewSyncer(r.Client)
	result, apiErr := syncer.Update(ctx, sysmap.Mapping{
		Key: sysmap.Key{
			RegionHost:  regionHost,
			Subaccount:  subaccount,
			VirtualHost: virtualHost,
			VirtualPort: virtualPort,
		},
		Body: planBody,
	})
	if apiErr != nil {
		resp.Diagnostics.AddError("Error updating cloud connector system mapping", apiErr.Error())
		return
	}

	responseModel, diags := model.SystemMappingValueFrom(ctx, plan, result.Mapping)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	diags = resp.State.Set(ctx, responseModel)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	identity := systemMappingResourceIdentityModel{
		Subaccount:  state.Subaccount,
		RegionHost:  state.RegionHost,
		VirtualHost: state.VirtualHost,
		VirtualPort: state.VirtualPort,
	}

	diags = resp.Identity.Set(ctx, identity)
	resp.Diagnostics.Append(diags...)
}

func (r *SystemMappingResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state model.SystemMappingConfig
	diags := req.State.Get(ctx, &state)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	key := sysmap.Key{
		RegionHost:  state.RegionHost.ValueString(),
		Subaccount:  state.Subaccount.ValueString(),
		VirtualHost: state.VirtualHost.ValueString(),
		VirtualPort: state.VirtualPort.ValueString(),
	}

	// Delete is idempotent: a 404 means the mapping is already gone and is
	// treated as success so a re-run of a partially destroyed batch does not
	// fail. Retryable server errors are retried with a bounded budget.
	syncer := sysmap.NewSyncer(r.Client)
	outcome, _, apiErr := syncer.Delete(ctx, key)
	if apiErr != nil {
		resp.Diagnostics.AddError("Error deleting cloud connector system mapping", apiErr.Error())
		return
	}

	if outcome == sysmap.OutcomeAlreadyDeleted {
		resp.Diagnostics.AddWarning(
			"System Mapping Already Absent",
			fmt.Sprintf("Cloud Connector returned 404 for system mapping %s:%s in subaccount %s; it is already deleted, so the delete is considered successful.",
				key.VirtualHost, key.VirtualPort, key.Subaccount),
		)
	}
}

func buildSystemMappingBody(ctx context.Context, action string, plan model.SystemMappingConfig) map[string]any {
	planBody := map[string]any{
		"virtualHost":        plan.VirtualHost.ValueString(),
		"virtualPort":        plan.VirtualPort.ValueString(),
		"localHost":          plan.InternalHost.ValueString(),
		"localPort":          plan.InternalPort.ValueString(),
		"protocol":           plan.Protocol.ValueString(),
		"backendType":        plan.BackendType.ValueString(),
		"authenticationMode": plan.AuthenticationMode.ValueString(),
	}

	// Optional fields (only if user provided them)
	addIfSet := func(attr types.String, key string) {
		if !attr.IsNull() && !attr.IsUnknown() {
			planBody[key] = attr.ValueString()
		}
	}

	addIfSet(plan.Description, "description")
	addIfSet(plan.HostInHeader, "hostInHeader")
	addIfSet(plan.Sid, "sid")
	addIfSet(plan.SAPRouter, "sapRouter")
	addIfSet(plan.SNCPartnerName, "sncPartnerName")

	// Handle case sensitive host in header values
	if !plan.HostInHeader.IsNull() && !plan.HostInHeader.IsUnknown() {
		planBody["hostInHeader"] = strings.ToUpper(plan.HostInHeader.ValueString())
	}

	// Handle allowed clients and blacklisted users (Update only)
	if action == actionUpdate {
		if !plan.AllowedClients.IsNull() && !plan.AllowedClients.IsUnknown() {
			var allowedClients []string
			plan.AllowedClients.ElementsAs(ctx, &allowedClients, false)
			planBody["allowedClients"] = allowedClients
		}

		if !plan.BlacklistedUsers.IsNull() && !plan.BlacklistedUsers.IsUnknown() {
			var blacklistedUsers []model.SystemMappingBlacklistedUsersData
			plan.BlacklistedUsers.ElementsAs(ctx, &blacklistedUsers, false)

			users := []map[string]string{}
			for _, u := range blacklistedUsers {
				users = append(users, map[string]string{
					"client": u.Client.ValueString(),
					"user":   u.User.ValueString(),
				})
			}
			planBody["blacklistedUsers"] = users
		}
	}
	return planBody
}

func (rs *SystemMappingResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	if req.ID != "" {
		idParts := strings.Split(req.ID, ",")

		if len(idParts) != 4 || idParts[0] == "" || idParts[1] == "" || idParts[2] == "" || idParts[3] == "" {
			resp.Diagnostics.AddError(
				"Unexpected Import Identifier",
				fmt.Sprintf("Expected import identifier with format: region_host, subaccount, virtual_host, virtual_port. Got: %q", req.ID),
			)
			return
		}

		if !uuidvalidator.UuidRegexp.MatchString(idParts[1]) {
			resp.Diagnostics.AddAttributeError(path.Root("subaccount"),
				"Invalid Import Identifier",
				fmt.Sprintf("subaccount must be a valid UUID. Got: %q", idParts[1]))
			return
		}

		if !importVirtualHostRegexp.MatchString(idParts[2]) {
			resp.Diagnostics.AddAttributeError(path.Root("virtual_host"),
				"Invalid Import Identifier",
				fmt.Sprintf("virtual_host must contain only lowercase letters, numbers, dots, and dashes. Got: %q", idParts[2]))
			return
		}

		if portCheck := systemMapping.ImportPortCheck(idParts[3]); !portCheck.Valid {
			resp.Diagnostics.AddAttributeError(path.Root("virtual_port"),
				"Invalid Import Identifier",
				fmt.Sprintf("virtual_port must be a numeric port (1-65535), sapmsSID (non-reserved SID), sapgwXX, or sapgwXXs. Got: %q. %s", idParts[3], portCheck.Message))
			return
		}

		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("region_host"), idParts[0])...)
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("subaccount"), idParts[1])...)
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("virtual_host"), idParts[2])...)
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("virtual_port"), idParts[3])...)

		return
	}

	var identity systemMappingResourceIdentityModel
	diags := resp.Identity.Get(ctx, &identity)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	if !uuidvalidator.UuidRegexp.MatchString(identity.Subaccount.ValueString()) {
		resp.Diagnostics.AddAttributeError(path.Root("subaccount"),
			"Invalid Import Identifier",
			fmt.Sprintf("subaccount must be a valid UUID. Got: %q", identity.Subaccount.ValueString()))
		return
	}

	if !importVirtualHostRegexp.MatchString(identity.VirtualHost.ValueString()) {
		resp.Diagnostics.AddAttributeError(path.Root("virtual_host"),
			"Invalid Import Identifier",
			fmt.Sprintf("virtual_host must contain only lowercase letters, numbers, dots, and dashes. Got: %q", identity.VirtualHost.ValueString()))
		return
	}

	if portCheck := systemMapping.ImportPortCheck(identity.VirtualPort.ValueString()); !portCheck.Valid {
		resp.Diagnostics.AddAttributeError(path.Root("virtual_port"),
			"Invalid Import Identifier",
			fmt.Sprintf("virtual_port must be a numeric port (1-65535), sapmsSID (non-reserved SID), sapgwXX, or sapgwXXs. Got: %q. %s", identity.VirtualPort.ValueString(), portCheck.Message))
		return
	}

	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("region_host"), identity.RegionHost)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("subaccount"), identity.Subaccount)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("virtual_host"), identity.VirtualHost)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("virtual_port"), identity.VirtualPort)...)
}
