package systemMapping

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Protocol values accepted by the scc_system_mapping resource.
var AllowedProtocols = []string{
	"HTTP", "HTTPS", "RFC", "RFCS", "RFCWS", "LDAP", "LDAPS", "TCP", "TCPS",
}

// numericOnlyProtocols accept only a numeric TCP/UDP-style port in 1..65535.
// The RFC family additionally accepts SAP service names (sapmsSID / sapgwXX).
var numericOnlyProtocols = map[string]struct{}{
	"HTTP": {}, "HTTPS": {}, "TCP": {}, "TCPS": {},
	"LDAP": {}, "LDAPS": {}, "RFCWS": {},
}

var (
	numericPortRe = regexp.MustCompile(`^[0-9]{1,5}$`)
	sapgwRFCRe    = regexp.MustCompile(`^sapgw([0-9]{2})$`)
	sapgwRFCSRe   = regexp.MustCompile(`^sapgw([0-9]{2})s$`)
	sapmsRe       = regexp.MustCompile(`^sapms([A-Z0-9]{3})$`)
	hostNameRe    = regexp.MustCompile(`^[a-z0-9.-]+$`)
)

// Reason codes give callers (batch reporters, tests, future tooling) a stable,
// machine-readable classification of a rejected port/host value.
const (
	ReasonOK               = "ok"
	ReasonEmpty            = "empty_value"
	ReasonProtocolInvalid  = "protocol_invalid"
	ReasonPortNotNumeric   = "port_not_numeric"
	ReasonPortOutOfRange   = "port_out_of_range"
	ReasonSAPGWFormat      = "sapgw_format_invalid"
	ReasonSAPMSFormat      = "sapms_format_invalid"
	ReasonReservedSID      = "reserved_sid"
	ReasonProtocolMismatch = "protocol_port_mismatch"
	ReasonHostFormat       = "host_format_invalid"
)

// PortCheck is the structured result of validating one port token against a
// protocol. Message is human-readable and always names the offending value and
// the allowed syntax so callers can surface it next to the mapping/field.
type PortCheck struct {
	Valid   bool
	Reason  string
	Message string
}

func validPortCheck() PortCheck {
	return PortCheck{Valid: true, Reason: ReasonOK}
}

func invalidPortCheck(reason, format string, args ...any) PortCheck {
	return PortCheck{Valid: false, Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// IsAllowedProtocol reports whether protocol is one of the supported SCC
// mapping protocols.
func IsAllowedProtocol(protocol string) bool {
	for _, p := range AllowedProtocols {
		if p == protocol {
			return true
		}
	}
	return false
}

// parsePortNumber parses a strictly numeric port token and reports the value.
// Unlike strconv.Atoi it rejects signs, spaces and leading-plus forms.
func parsePortNumber(value string) (int, bool) {
	if !numericPortRe.MatchString(value) {
		return 0, false
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return 0, false
	}
	return n, true
}

// CheckPortValue validates virtual_port/internal_port for the given protocol.
//
// Rules (aligned with the Cloud Connector UI and RFC/RFCS service naming):
//   - HTTP(S), TCP/TCPS, LDAP/LDAPS, RFCWS: numeric 1–65535.
//   - RFC: numeric 1–65535, sapgwXX with XX in 00–99, or sapmsSID where SID is
//     exactly three uppercase alphanumeric characters starting with a letter
//     and not one of the reserved SIDs (SAP, SYS, ...).
//   - RFCS: same as RFC but the gateway service uses the trailing-s form
//     sapgwXXs.
//
// A protocol that is not part of AllowedProtocols is treated as "no port rule
// applies here" (Valid=true); the protocol attribute itself is validated
// separately by the schema OneOf and by ValidateMappingBatch.
func CheckPortValue(protocol, value string) PortCheck {
	if value == "" {
		return invalidPortCheck(ReasonEmpty, "port value must not be empty for protocol %q", protocol)
	}

	if _, ok := numericOnlyProtocols[protocol]; ok {
		return checkNumericPort(protocol, value)
	}

	switch protocol {
	case "RFC":
		return checkRFCPort(value)
	case "RFCS":
		return checkRFCSPort(value)
	default:
		// Unknown protocol: the protocol validator owns that error.
		return validPortCheck()
	}
}

func checkNumericPort(protocol, value string) PortCheck {
	n, numeric := parsePortNumber(value)
	if !numeric {
		return invalidPortCheck(ReasonPortNotNumeric,
			"Value %q is not a valid port for protocol %q: expected a numeric port between 1 and 65535.",
			value, protocol)
	}
	if n < 1 || n > 65535 {
		return invalidPortCheck(ReasonPortOutOfRange,
			"Value %q is out of range for protocol %q: port must be between 1 and 65535 (got %d).",
			value, protocol, n)
	}
	return validPortCheck()
}

func checkRFCPort(value string) PortCheck {
	if n, ok := parsePortNumber(value); ok {
		if n >= 1 && n <= 65535 {
			return validPortCheck()
		}
		return invalidPortCheck(ReasonPortOutOfRange,
			"Value %q is not valid for RFC: numeric ports must be between 1 and 65535 (got %d).", value, n)
	}

	if m := sapgwRFCRe.FindStringSubmatch(value); m != nil {
		// The regex already constrains XX to two digits 00–99.
		return validPortCheck()
	}

	if m := sapmsRe.FindStringSubmatch(value); m != nil {
		sid := m[1]
		if _, reserved := ReservedSIDs[sid]; reserved {
			return invalidPortCheck(ReasonReservedSID,
				"Value %q is not valid for RFC: %q is a reserved SAP system ID and must not be used as the SID in sapmsSID. "+
					"Choose a non-reserved 3-character SID such as sapmsPRD or sapmsDEV.",
				value, sid)
		}
		if !isValidSID(sid) {
			return invalidPortCheck(ReasonSAPMSFormat,
				"Value %q is not valid for RFC: the SID %q must be exactly 3 uppercase letters/digits starting with a letter.",
				value, sid)
		}
		return validPortCheck()
	}

	// Precise near-miss diagnostics for the two SAP service-name families.
	lower := strings.ToLower(value)
	if strings.HasPrefix(lower, "sapms") {
		return diagnoseSapms(value)
	}
	if strings.HasPrefix(lower, "sapgw") {
		return diagnoseSapgwRFC(value)
	}

	return invalidPortCheck(ReasonProtocolMismatch,
		"Value %q is not valid for protocol RFC. Allowed formats: numeric port 1–65535, "+
			"sapgwXX (XX = 00–99, e.g. sapgw00), or sapmsSID with a non-reserved 3-character SID "+
			"(e.g. sapmsPRD). Reserved SIDs such as SAP and SYS are rejected.", value)
}

func checkRFCSPort(value string) PortCheck {
	if n, ok := parsePortNumber(value); ok {
		if n >= 1 && n <= 65535 {
			return validPortCheck()
		}
		return invalidPortCheck(ReasonPortOutOfRange,
			"Value %q is not valid for RFCS: numeric ports must be between 1 and 65535 (got %d).", value, n)
	}

	if m := sapgwRFCSRe.FindStringSubmatch(value); m != nil {
		return validPortCheck()
	}

	if m := sapmsRe.FindStringSubmatch(value); m != nil {
		sid := m[1]
		if _, reserved := ReservedSIDs[sid]; reserved {
			return invalidPortCheck(ReasonReservedSID,
				"Value %q is not valid for RFCS: %q is a reserved SAP system ID and must not be used as the SID in sapmsSID. "+
					"Choose a non-reserved 3-character SID such as sapmsPRD or sapmsDEV.",
				value, sid)
		}
		if !isValidSID(sid) {
			return invalidPortCheck(ReasonSAPMSFormat,
				"Value %q is not valid for RFCS: the SID %q must be exactly 3 uppercase letters/digits starting with a letter.",
				value, sid)
		}
		return validPortCheck()
	}

	lower := strings.ToLower(value)
	if strings.HasPrefix(lower, "sapms") {
		return diagnoseSapms(value)
	}
	if strings.HasPrefix(lower, "sapgw") {
		return diagnoseSapgwRFCS(value)
	}

	return invalidPortCheck(ReasonProtocolMismatch,
		"Value %q is not valid for protocol RFCS. Allowed formats: numeric port 1–65535, "+
			"sapgwXXs (XX = 00–99, e.g. sapgw00s), or sapmsSID with a non-reserved 3-character SID "+
			"(e.g. sapmsPRD). Reserved SIDs such as SAP and SYS are rejected.", value)
}

func diagnoseSapms(value string) PortCheck {
	tail := value[len("sapms"):]
	if len(tail) == 0 {
		return invalidPortCheck(ReasonSAPMSFormat,
			"Value %q is not valid: sapms must be followed by exactly 3 SID characters, e.g. sapmsPRD.", value)
	}
	if len(tail) != 3 {
		return invalidPortCheck(ReasonSAPMSFormat,
			"Value %q is not valid: the SID portion %q must be exactly 3 characters (got %d). Example: sapmsPRD.",
			value, tail, len(tail))
	}
	if sid := strings.ToUpper(tail); sid == tail {
		if _, reserved := ReservedSIDs[tail]; reserved {
			return invalidPortCheck(ReasonReservedSID,
				"Value %q is not valid: %q is a reserved SAP system ID and must not be used in sapmsSID.", value, tail)
		}
	}
	return invalidPortCheck(ReasonSAPMSFormat,
		"Value %q is not valid: the SID portion %q must be exactly 3 uppercase letters/digits starting with a letter; "+
			"lowercase SIDs are not accepted (write e.g. sapmsPRD, not sapmsprd).", value, tail)
}

func diagnoseSapgwRFC(value string) PortCheck {
	tail := value[len("sapgw"):]
	if strings.HasSuffix(strings.ToLower(tail), "s") {
		return invalidPortCheck(ReasonProtocolMismatch,
			"Value %q is a secure-RFC gateway service name (trailing 's'); use it with protocol RFCS, "+
				"or drop the trailing 's' for plain RFC (e.g. sapgw00).", value)
	}
	if len(tail) != 2 || !isDigits(tail) {
		return invalidPortCheck(ReasonSAPGWFormat,
			"Value %q is not valid for RFC: sapgw must be followed by exactly two instance digits 00–99, e.g. sapgw00 or sapgw36.",
			value)
	}
	return invalidPortCheck(ReasonSAPGWFormat,
		"Value %q is not valid for RFC: the gateway instance number must be between 00 and 99.", value)
}

func diagnoseSapgwRFCS(value string) PortCheck {
	tail := value[len("sapgw"):]
	if !strings.HasSuffix(tail, "s") {
		return invalidPortCheck(ReasonProtocolMismatch,
			"Value %q is a plain-RFC gateway service name; for protocol RFCS the secure form requires a trailing 's' "+
				"(e.g. sapgw00s).", value)
	}
	digits := tail[:len(tail)-1]
	if len(digits) != 2 || !isDigits(digits) {
		return invalidPortCheck(ReasonSAPGWFormat,
			"Value %q is not valid for RFCS: sapgw must be followed by exactly two instance digits 00–99 and then 's', "+
				"e.g. sapgw00s or sapgw36s.", value)
	}
	return invalidPortCheck(ReasonSAPGWFormat,
		"Value %q is not valid for RFCS: the secure gateway instance number must be between 00 and 99.", value)
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// CheckHostValue validates a virtual_host/internal_host token using the same
// rule as the schema validators: lowercase letters, digits, dots and dashes.
func CheckHostValue(field, value string) PortCheck {
	if value == "" {
		return invalidPortCheck(ReasonEmpty, "%s must not be empty.", field)
	}
	if !hostNameRe.MatchString(value) {
		return invalidPortCheck(ReasonHostFormat,
			"%s=%q is invalid: host names may contain only lowercase letters (a-z), digits (0-9), dots ('.') and dashes ('-'); "+
				"underscores and uppercase characters are not allowed.", field, value)
	}
	return validPortCheck()
}

// ValidateImportPortToken validates the virtual_port token carried by an import
// identifier, where the protocol is unavailable. It accepts the union of all
// supported port/service syntaxes and — unlike the legacy permissive regex —
// enforces the numeric 1–65535 range, the sapgw digit range and the reserved
// SID rejection.
func ValidateImportPortToken(value string) bool {
	return ImportPortCheck(value).Valid
}

// ImportPortCheck is the structured counterpart of ValidateImportPortToken.
func ImportPortCheck(value string) PortCheck {
	if n, ok := parsePortNumber(value); ok {
		if n >= 1 && n <= 65535 {
			return validPortCheck()
		}
		return invalidPortCheck(ReasonPortOutOfRange,
			"virtual_port %q is out of range: numeric port must be between 1 and 65535 (got %d).", value, n)
	}
	if sapgwRFCRe.MatchString(value) || sapgwRFCSRe.MatchString(value) {
		return validPortCheck()
	}
	if m := sapmsRe.FindStringSubmatch(value); m != nil {
		sid := m[1]
		if _, reserved := ReservedSIDs[sid]; reserved {
			return invalidPortCheck(ReasonReservedSID,
				"virtual_port %q is invalid: %q is a reserved SAP system ID and must not be used in sapmsSID.", value, sid)
		}
		if !isValidSID(sid) {
			return invalidPortCheck(ReasonSAPMSFormat,
				"virtual_port %q is invalid: the SID %q must be exactly 3 uppercase alphanumeric characters starting with a letter.",
				value, sid)
		}
		return validPortCheck()
	}
	return invalidPortCheck(ReasonProtocolMismatch,
		"virtual_port %q is not a numeric port (1-65535), sapmsSID (non-reserved SID), sapgwXX, or sapgwXXs.", value)
}
