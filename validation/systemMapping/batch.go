package systemMapping

import (
	"fmt"
	"strings"
)

// MappingSpec is one row of a bulk system-mapping import. Ref is an optional
// human-readable label that identifies the row in diagnostics (for example a
// Terraform resource address such as
// "scc_system_mapping.mappings[\"erp-prod\"]" or a CSV row key). When empty,
// the row is identified by its zero-based Index as "mapping #<index>".
type MappingSpec struct {
	Ref          string
	Index        int
	VirtualHost  string
	VirtualPort  string
	InternalHost string
	InternalPort string
	Protocol     string
}

// FieldError pinpoints a single invalid field on a single mapping row. Every
// field of every row is validated so a batch report lists all problems at once
// instead of failing on the first bad row.
type FieldError struct {
	MappingRef string
	Index      int
	Field      string
	Value      string
	Protocol   string
	Reason     string
	Message    string
}

// Error renders the diagnostic as a single locatable line:
//
//	mapping #3 "erp-prod" [virtual_port]: value "sapmsSAP" invalid for protocol RFC: ...
func (e FieldError) Error() string {
	label := e.MappingRef
	if label == "" {
		label = fmt.Sprintf("mapping #%d", e.Index)
	} else {
		label = fmt.Sprintf("mapping #%d %q", e.Index, e.MappingRef)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s [field %s]", label, e.Field)
	if e.Protocol != "" {
		fmt.Fprintf(&b, " (protocol %s)", e.Protocol)
	}
	if e.Value != "" {
		fmt.Fprintf(&b, ": value %q", e.Value)
	}
	fmt.Fprintf(&b, ": %s", e.Message)
	return b.String()
}

// BatchValidationError aggregates all field errors found in a batch. It
// implements error so callers can return it directly from an import command.
type BatchValidationError struct {
	Errors []FieldError
}

func (e *BatchValidationError) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return "system mapping batch validation failed"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "system mapping batch validation failed with %d error(s):", len(e.Errors))
	for _, fe := range e.Errors {
		b.WriteString("\n  - ")
		b.WriteString(fe.Error())
	}
	return b.String()
}

// Unwrap exposes the individual field errors for errors.As/Is style handling.
func (e *BatchValidationError) Unwrap() []error {
	errs := make([]error, len(e.Errors))
	for i := range e.Errors {
		fe := e.Errors[i]
		errs[i] = fe
	}
	return errs
}

// ValidateMappingBatch validates every mapping in specs and returns one
// FieldError per invalid field. It never short-circuits: a single bad row does
// not hide the problems in the remaining rows, and valid rows produce no
// errors (so legal port/service-name spellings are never false-positive
// rejected).
func ValidateMappingBatch(specs []MappingSpec) []FieldError {
	var errs []FieldError
	for _, spec := range specs {
		errs = append(errs, validateMappingSpec(spec)...)
	}
	return errs
}

// ValidateMappingBatchError is a convenience wrapper that returns nil when the
// whole batch is valid and a *BatchValidationError otherwise.
func ValidateMappingBatchError(specs []MappingSpec) error {
	errs := ValidateMappingBatch(specs)
	if len(errs) == 0 {
		return nil
	}
	return &BatchValidationError{Errors: errs}
}

func validateMappingSpec(spec MappingSpec) []FieldError {
	var errs []FieldError

	add := func(field, value, reason, message string) {
		errs = append(errs, FieldError{
			MappingRef: spec.Ref,
			Index:      spec.Index,
			Field:      field,
			Value:      value,
			Protocol:   spec.Protocol,
			Reason:     reason,
			Message:    message,
		})
	}

	protocol := spec.Protocol
	if protocol == "" {
		add("protocol", "", ReasonEmpty, "protocol must be one of: "+strings.Join(AllowedProtocols, ", "))
	} else if !IsAllowedProtocol(protocol) {
		add("protocol", protocol, ReasonProtocolInvalid,
			fmt.Sprintf("protocol %q is not allowed. Allowed protocols: %s.", protocol, strings.Join(AllowedProtocols, ", ")))
	}

	if check := CheckHostValue("virtual_host", spec.VirtualHost); !check.Valid {
		add("virtual_host", spec.VirtualHost, check.Reason, check.Message)
	}
	if check := CheckHostValue("internal_host", spec.InternalHost); !check.Valid {
		add("internal_host", spec.InternalHost, check.Reason, check.Message)
	}

	// Port rules depend on a known protocol for syntax classification;
	// CheckPortValue still reports empty ports and defers non-empty values
	// under an unknown protocol to the protocol error above.
	if check := CheckPortValue(protocol, spec.VirtualPort); !check.Valid {
		add("virtual_port", spec.VirtualPort, check.Reason, check.Message)
	}
	if check := CheckPortValue(protocol, spec.InternalPort); !check.Valid {
		add("internal_port", spec.InternalPort, check.Reason, check.Message)
	}

	return errs
}

// FormatBatchReport renders field errors as a stable, operator-facing report
// with one line per problem. Returns an empty string when errs is empty.
func FormatBatchReport(errs []FieldError) string {
	if len(errs) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "System mapping batch validation: %d invalid field(s) across %d mapping(s).",
		len(errs), countAffectedMappings(errs))
	for _, fe := range errs {
		b.WriteString("\n")
		b.WriteString(fe.Error())
	}
	return b.String()
}

func countAffectedMappings(errs []FieldError) int {
	seen := make(map[string]struct{})
	for _, fe := range errs {
		key := fmt.Sprintf("%d\x00%s", fe.Index, fe.MappingRef)
		seen[key] = struct{}{}
	}
	return len(seen)
}
