package systemMapping

import (
	"errors"
	"strings"
	"testing"
)

func validBatchSpecs() []MappingSpec {
	return []MappingSpec{
		{Index: 0, Ref: "erp-prod", VirtualHost: "vh-erp", VirtualPort: "3200", InternalHost: "erp.internal", InternalPort: "3200", Protocol: "RFC"},
		{Index: 1, Ref: "msg-lb", VirtualHost: "vh-msg", VirtualPort: "sapmsPRD", InternalHost: "prd-msg", InternalPort: "sapmsPRD", Protocol: "RFC"},
		{Index: 2, Ref: "gw-sec", VirtualHost: "vh-gw", VirtualPort: "sapgw00s", InternalHost: "gw.internal", InternalPort: "sapgw00s", Protocol: "RFCS"},
		{Index: 3, Ref: "web", VirtualHost: "web.example.com", VirtualPort: "443", InternalHost: "web.internal", InternalPort: "8080", Protocol: "HTTPS"},
		{Index: 4, Ref: "ldap", VirtualHost: "ldap-vh", VirtualPort: "636", InternalHost: "ldap.internal", InternalPort: "636", Protocol: "LDAPS"},
	}
}

func TestValidateMappingBatch_AllValidNoErrors(t *testing.T) {
	errs := ValidateMappingBatch(validBatchSpecs())
	if len(errs) != 0 {
		t.Fatalf("expected no errors for legal batch, got %d:\n%s", len(errs), FormatBatchReport(errs))
	}
	if err := ValidateMappingBatchError(validBatchSpecs()); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestValidateMappingBatch_CollectsAllAndLocatesMappingAndField(t *testing.T) {
	specs := []MappingSpec{
		// row 0 is fully legal — must not be reported
		{Index: 0, Ref: "good-row", VirtualHost: "vh0", VirtualPort: "80", InternalHost: "ih0", InternalPort: "80", Protocol: "HTTP"},
		// row 1: reserved SID on BOTH ports + bad protocol-independent host
		{Index: 1, Ref: "bad-sap", VirtualHost: "vh1", VirtualPort: "sapmsSAP", InternalHost: "ih1", InternalPort: "sapmsSYS", Protocol: "RFC"},
		// row 2: protocol/port mismatch (service name under HTTP)
		{Index: 2, Ref: "mismatch", VirtualHost: "vh2", VirtualPort: "sapgw00", InternalHost: "ih2", InternalPort: "99999", Protocol: "HTTP"},
		// row 3: unknown protocol
		{Index: 3, Ref: "bad-proto", VirtualHost: "VH3", VirtualPort: "1", InternalHost: "ih3", InternalPort: "1", Protocol: "FTP"},
	}

	errs := ValidateMappingBatch(specs)
	if len(errs) != 6 { // 2 ports row1 + host row3 + port row2 internal + virtual row2 + protocol row3 = 6
		t.Fatalf("expected 6 field errors, got %d:\n%s", len(errs), FormatBatchReport(errs))
	}

	// Every error must carry enough coordinates to find the exact row/field.
	byField := map[string]FieldError{}
	for _, fe := range errs {
		if fe.MappingRef == "" {
			t.Errorf("error missing MappingRef: %+v", fe)
		}
		if fe.Field == "" || fe.Message == "" || fe.Reason == "" {
			t.Errorf("error missing field/reason/message: %+v", fe)
		}
		key := fe.MappingRef + "/" + fe.Field
		byField[key] = fe
	}

	sapVirtual, ok := byField["bad-sap/virtual_port"]
	if !ok {
		t.Fatalf("missing bad-sap/virtual_port error: %s", FormatBatchReport(errs))
	}
	if sapVirtual.Reason != ReasonReservedSID || !strings.Contains(sapVirtual.Message, "SAP") {
		t.Errorf("bad-sap virtual_port should be reserved_sid naming SAP: %+v", sapVirtual)
	}
	if !strings.Contains(sapVirtual.Error(), "bad-sap") || !strings.Contains(sapVirtual.Error(), "virtual_port") ||
		!strings.Contains(sapVirtual.Error(), "sapmsSAP") || !strings.Contains(sapVirtual.Error(), "RFC") {
		t.Errorf("locatable error line missing coordinates: %s", sapVirtual.Error())
	}

	sapInternal, ok := byField["bad-sap/internal_port"]
	if !ok || sapInternal.Reason != ReasonReservedSID || !strings.Contains(sapInternal.Message, "SYS") {
		t.Errorf("expected bad-sap/internal_port reserved SYS error, got %+v", byField["bad-sap/internal_port"])
	}

	mismatchInternal, ok := byField["mismatch/internal_port"]
	if !ok || mismatchInternal.Reason != ReasonPortOutOfRange {
		t.Errorf("expected mismatch/internal_port out-of-range, got %+v", byField["mismatch/internal_port"])
	}
	mismatchVirtual, ok := byField["mismatch/virtual_port"]
	if !ok || mismatchVirtual.Reason != ReasonPortNotNumeric {
		t.Errorf("expected mismatch/virtual_port non-numeric for HTTP, got %+v", byField["mismatch/virtual_port"])
	}

	badProto, ok := byField["bad-proto/protocol"]
	if !ok || badProto.Reason != ReasonProtocolInvalid {
		t.Errorf("expected bad-proto/protocol error, got %+v", byField["bad-proto/protocol"])
	}
	badHost, ok := byField["bad-proto/virtual_host"]
	if !ok || badHost.Reason != ReasonHostFormat {
		t.Errorf("expected bad-proto/virtual_host host format error, got %+v", byField["bad-proto/virtual_host"])
	}

	// The legal row must be absent from the report entirely.
	for _, fe := range errs {
		if fe.MappingRef == "good-row" {
			t.Errorf("legal mapping was falsely reported: %s", fe.Error())
		}
	}

	report := FormatBatchReport(errs)
	if !strings.Contains(report, "bad-sap") || !strings.Contains(report, "mismatch") || !strings.Contains(report, "6 invalid field(s)") {
		t.Errorf("batch report missing summary/rows:\n%s", report)
	}

	var batchErr *BatchValidationError
	if err := ValidateMappingBatchError(specs); !errors.As(err, &batchErr) {
		t.Fatalf("expected *BatchValidationError via errors.As, got %T: %v", err, err)
	} else if len(batchErr.Errors) != len(errs) {
		t.Errorf("BatchValidationError has %d errors, want %d", len(batchErr.Errors), len(errs))
	}
}

func TestValidateMappingBatch_EmptyAndMissingFields(t *testing.T) {
	errs := ValidateMappingBatch([]MappingSpec{{Index: 0}})
	// protocol + 4 host/port fields all empty = 5 errors
	if len(errs) != 5 {
		t.Fatalf("expected 5 empty-field errors, got %d: %s", len(errs), FormatBatchReport(errs))
	}
	for _, fe := range errs {
		if fe.Reason != ReasonEmpty {
			t.Errorf("expected empty reason for %s, got %q", fe.Field, fe.Reason)
		}
	}
}

func TestFormatBatchReport_Empty(t *testing.T) {
	if got := FormatBatchReport(nil); got != "" {
		t.Errorf("FormatBatchReport(nil) = %q, want empty", got)
	}
}
