package systemMapping

import (
	"context"
	"fmt"
	"regexp"
	"strconv"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

// ReservedSIDs lists SAP system IDs that are reserved by SAP/RFC tooling and
// must never be accepted as the SID portion of a sapmsSID service name
// (e.g. sapmsSAP, sapmsSYS). The set is case-sensitive: SIDs are uppercase.
var ReservedSIDs = map[string]struct{}{
	"ADD": {}, "ALL": {}, "AND": {}, "ANY": {}, "ASC": {}, "AUX": {}, "COM": {}, "CON": {}, "DBA": {}, "END": {},
	"EPS": {}, "FOR": {}, "GID": {}, "IBM": {}, "INT": {}, "KEY": {}, "LOG": {}, "LPT": {}, "MON": {}, "NIX": {},
	"NOT": {}, "NUL": {}, "OFF": {}, "OMS": {}, "PRN": {}, "RAW": {}, "ROW": {}, "SAP": {}, "SET": {}, "SGA": {},
	"SHG": {}, "SID": {}, "SQL": {}, "SYS": {}, "TMP": {}, "TOP": {}, "UID": {}, "USE": {}, "USR": {}, "VAR": {},
}

// reservedSIDs is the unexported alias kept for the package's original helpers.
var reservedSIDs = ReservedSIDs

// --- Wrapper ---
type PortValidator struct{}

func (v PortValidator) Description(_ context.Context) string {
	return "Validates internal_port/virtual_port based on protocol"
}

func (v PortValidator) MarkdownDescription(ctx context.Context) string {
	return v.Description(ctx)
}

func (v PortValidator) ValidateString(ctx context.Context, req validator.StringRequest, resp *validator.StringResponse) {
	if req.ConfigValue.IsNull() || req.ConfigValue.IsUnknown() {
		return
	}

	var protocol types.String
	diags := req.Config.GetAttribute(ctx, path.Root("protocol"), &protocol)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	portValue := req.ConfigValue.ValueString()
	protocolValue := protocol.ValueString()

	check := CheckPortValue(protocolValue, portValue)
	if check.Valid {
		return
	}

	// Keep the historical diagnostic titles per protocol while putting the
	// precise reason, value and allowed syntax into the detail. req.Path carries
	// the concrete attribute (virtual_port / internal_port), and Terraform
	// prefixes it with the resource address, so a batch of mappings reports
	// exactly which mapping and field failed.
	switch protocolValue {
	case "RFC":
		resp.Diagnostics.AddAttributeError(
			req.Path,
			"Invalid RFC Value",
			check.Message,
		)
	case "RFCS":
		resp.Diagnostics.AddAttributeError(
			req.Path,
			"Invalid RFCS Value",
			check.Message,
		)
	default:
		resp.Diagnostics.AddAttributeError(
			req.Path,
			"Invalid Port",
			fmt.Sprintf("Protocol %q: %s", protocolValue, check.Message),
		)
	}
}

func isNumericInRange(s string, min, max int) bool {
	if !regexp.MustCompile(`^[0-9]{1,5}$`).MatchString(s) {
		return false
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return false
	}
	return n >= min && n <= max
}

func isValidSID(sid string) bool {
	// Must be exactly 3 chars
	if len(sid) != 3 {
		return false
	}
	// Only uppercase alphanumeric
	if !regexp.MustCompile(`^[A-Z0-9]+$`).MatchString(sid) {
		return false
	}
	// First char must be a letter
	if !regexp.MustCompile(`^[A-Z]`).MatchString(string(sid[0])) {
		return false
	}
	// Reserved check
	if _, reserved := reservedSIDs[sid]; reserved {
		return false
	}
	return true
}

func isValidSapms(value string) bool {
	re := regexp.MustCompile(`^sapms([A-Z0-9]{3})$`)
	m := re.FindStringSubmatch(value)
	if m == nil {
		return false
	}
	return isValidSID(m[1])
}

func ValidateHTTPPort(value string) bool {
	return isNumericInRange(value, 1, 65535)
}

func ValidateRFCValue(value string) bool {
	return isNumericInRange(value, 1, 65535) ||
		regexp.MustCompile(`^sapgw[0-9]{2}$`).MatchString(value) ||
		isValidSapms(value)
}

func ValidateRFCSValue(value string) bool {
	return isNumericInRange(value, 1, 65535) ||
		regexp.MustCompile(`^sapgw[0-9]{2}s$`).MatchString(value) ||
		isValidSapms(value)
}

func ValidatePort() validator.String {
	return PortValidator{}
}
