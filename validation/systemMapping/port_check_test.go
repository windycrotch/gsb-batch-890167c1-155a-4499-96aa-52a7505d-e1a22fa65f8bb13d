package systemMapping

import (
	"strings"
	"testing"
)

func TestCheckPortValue_ProtocolMatrix(t *testing.T) {
	tests := []struct {
		name       string
		protocol   string
		value      string
		wantOK     bool
		wantReason string
		wantSub    string // substring that must appear in the message when invalid
	}{
		// --- Numeric-only protocols: valid spellings must not be rejected ---
		{"HTTP numeric", "HTTP", "8080", true, ReasonOK, ""},
		{"HTTPS numeric max", "HTTPS", "65535", true, ReasonOK, ""},
		{"TCP numeric min", "TCP", "1", true, ReasonOK, ""},
		{"TCPS numeric", "TCPS", "443", true, ReasonOK, ""},
		{"LDAP numeric", "LDAP", "389", true, ReasonOK, ""},
		{"LDAPS numeric", "LDAPS", "636", true, ReasonOK, ""},
		{"RFCWS numeric", "RFCWS", "9000", true, ReasonOK, ""},

		{"HTTP service name rejected", "HTTP", "sapgw00", false, ReasonPortNotNumeric, "numeric port"},
		{"HTTP zero", "HTTP", "0", false, ReasonPortOutOfRange, "1 and 65535"},
		{"HTTP too large", "HTTP", "65536", false, ReasonPortOutOfRange, "65535"},
		{"HTTP alpha", "HTTP", "abc", false, ReasonPortNotNumeric, "numeric port"},
		{"HTTP empty", "HTTP", "", false, ReasonEmpty, "empty"},

		// --- RFC: service names allowed ---
		{"RFC numeric", "RFC", "3200", true, ReasonOK, ""},
		{"RFC sapgw00", "RFC", "sapgw00", true, ReasonOK, ""},
		{"RFC sapgw99", "RFC", "sapgw99", true, ReasonOK, ""},
		{"RFC sapmsPRD", "RFC", "sapmsPRD", true, ReasonOK, ""},
		{"RFC sapmsA01", "RFC", "sapmsA01", true, ReasonOK, ""},
		{"RFC sapmsDEV", "RFC", "sapmsDEV", true, ReasonOK, ""},

		// --- RFC: reserved SIDs must be rejected, with precise reason ---
		{"RFC reserved SAP", "RFC", "sapmsSAP", false, ReasonReservedSID, "SAP"},
		{"RFC reserved SYS", "RFC", "sapmsSYS", false, ReasonReservedSID, "SYS"},
		{"RFC reserved ALL", "RFC", "sapmsALL", false, ReasonReservedSID, "ALL"},
		{"RFC reserved COM", "RFC", "sapmsCOM", false, ReasonReservedSID, "COM"},

		// --- RFC: malformed service names ---
		{"RFC sapgw100", "RFC", "sapgw100", false, ReasonSAPGWFormat, "00"},
		{"RFC sapgw missing digits", "RFC", "sapgw", false, ReasonSAPGWFormat, "two"},
		{"RFC sapms lowercase", "RFC", "sapmsprd", false, ReasonSAPMSFormat, "uppercase"},
		{"RFC sapms too short", "RFC", "sapmsPR", false, ReasonSAPMSFormat, "exactly 3"},
		{"RFC sapms too long", "RFC", "sapmsPRDD", false, ReasonSAPMSFormat, "exactly 3"},
		{"RFC sapms digit first", "RFC", "sapms1AB", false, ReasonSAPMSFormat, "letter"},
		{"RFC secure name on plain protocol", "RFC", "sapgw00s", false, ReasonProtocolMismatch, "RFCS"},
		{"RFC garbage", "RFC", "not-a-port", false, ReasonProtocolMismatch, "Allowed formats"},

		// --- RFCS: secure gateway form ---
		{"RFCS sapgw00s", "RFCS", "sapgw00s", true, ReasonOK, ""},
		{"RFCS sapgw99s", "RFCS", "sapgw99s", true, ReasonOK, ""},
		{"RFCS sapmsPRD", "RFCS", "sapmsPRD", true, ReasonOK, ""},
		{"RFCS numeric", "RFCS", "4800", true, ReasonOK, ""},
		{"RFCS reserved SAP", "RFCS", "sapmsSAP", false, ReasonReservedSID, "SAP"},
		{"RFCS reserved SYS", "RFCS", "sapmsSYS", false, ReasonReservedSID, "SYS"},
		{"RFCS plain sapgw without s", "RFCS", "sapgw01", false, ReasonProtocolMismatch, "trailing 's'"},
		{"RFCS sapgw100s", "RFCS", "sapgw100s", false, ReasonSAPGWFormat, "00"},
		{"RFCS lowercase sapms", "RFCS", "sapmsxyz", false, ReasonSAPMSFormat, "uppercase"},

		// --- Unknown protocol is owned by the protocol validator ---
		{"unknown protocol defers", "FTP", "sapmsSAP", true, ReasonOK, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			check := CheckPortValue(tt.protocol, tt.value)
			if check.Valid != tt.wantOK {
				t.Fatalf("CheckPortValue(%q, %q).Valid = %v (reason=%s msg=%q), want %v",
					tt.protocol, tt.value, check.Valid, check.Reason, check.Message, tt.wantOK)
			}
			if tt.wantReason != "" && check.Reason != tt.wantReason {
				t.Errorf("Reason = %q, want %q (message: %s)", check.Reason, tt.wantReason, check.Message)
			}
			if tt.wantSub != "" && !strings.Contains(check.Message, tt.wantSub) {
				t.Errorf("message %q does not contain %q", check.Message, tt.wantSub)
			}
			if !tt.wantOK && !strings.Contains(check.Message, tt.value) && tt.value != "" {
				t.Errorf("error message should name the offending value %q: %q", tt.value, check.Message)
			}
		})
	}
}

func TestCheckHostValue(t *testing.T) {
	valid := []string{"vh-1", "app.example.com", "10.0.0.1", "a.b-c.d", "host01"}
	for _, h := range valid {
		if c := CheckHostValue("virtual_host", h); !c.Valid {
			t.Errorf("host %q should be valid, got: %s", h, c.Message)
		}
	}
	invalid := []string{"BadHost", "host_under", "has space"}
	for _, h := range invalid {
		if c := CheckHostValue("virtual_host", h); c.Valid {
			t.Errorf("host %q should be invalid", h)
		}
	}

	// The schema's host regex deliberately permits leading/trailing dots and
	// dashes (it only excludes uppercase, underscores and other characters);
	// the batch checker must not reject those legal spellings.
	permissive := []string{"-leading", "trailing-", ".dot", "a-b.c-d"}
	for _, h := range permissive {
		if c := CheckHostValue("virtual_host", h); !c.Valid {
			t.Errorf("host %q should be accepted by the schema rule, got: %s", h, c.Message)
		}
	}
}

func TestImportPortCheck_UnionWithReservedRejection(t *testing.T) {
	valid := []string{"900", "1", "65535", "sapgw00", "sapgw99", "sapgw00s", "sapgw99s", "sapmsPRD", "sapmsA01"}
	for _, v := range valid {
		if !ValidateImportPortToken(v) {
			t.Errorf("import token %q should be accepted", v)
		}
	}
	invalid := []string{"0", "65536", "99999", "sapmsSAP", "sapmsSYS", "sapmsALL", "sapgw100", "sapgw100s", "sapmsabc", "bogus"}
	for _, v := range invalid {
		check := ImportPortCheck(v)
		if check.Valid {
			t.Errorf("import token %q should be rejected", v)
		}
	}

	// The specific regression: the legacy permissive import regex accepted
	// sapmsSAP / sapmsSYS; the shared checker must not.
	for _, sid := range []string{"SAP", "SYS"} {
		check := ImportPortCheck("sapms" + sid)
		if check.Valid || check.Reason != ReasonReservedSID {
			t.Errorf("sapms%s: got valid=%v reason=%s, want reserved_sid", sid, check.Valid, check.Reason)
		}
	}
}
