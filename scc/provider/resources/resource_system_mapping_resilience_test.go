package resources_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SAP/terraform-provider-scc/scc/provider/tfutils"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/stretchr/testify/assert"
)

// resilienceMock is a small TLS mock of the SCC system-mapping API used by the
// resource-level resilience tests. It counts requests and can inject 5xx
// failures and 404-on-delete; duplicate collection POSTs return 409.
type resilienceMock struct {
	mu        sync.Mutex
	records   map[string]map[string]any
	post503   map[string]int
	delete404 bool

	postCalls    atomic.Int64
	deleteCalls  atomic.Int64
	getCalls     atomic.Int64
	versionCalls atomic.Int64
}

func newResilienceMock() *resilienceMock {
	return &resilienceMock{
		records: map[string]map[string]any{},
		post503: map[string]int{},
	}
}

// bodyKey derives the server-side key from a create/update body's identity.
func bodyKey(payload map[string]any) string {
	return fmt.Sprintf("%v:%v", payload["virtualHost"], payload["virtualPort"])
}

// pathKey extracts vh:vp from an item URL path.
func pathKey(path string) string {
	parts := strings.Split(strings.TrimPrefix(path, "/api/v1/configuration/subaccounts/"), "/")
	if len(parts) < 4 {
		return ""
	}
	return parts[3]
}

func (m *resilienceMock) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/v1/connector/version"):
			m.versionCalls.Add(1)
			writeResJSON(w, http.StatusOK, map[string]string{"version": "2.16.0"})
			return
		case !strings.Contains(r.URL.Path, "/systemMappings"):
			writeResJSON(w, http.StatusNotFound, map[string]string{"message": "unknown"})
			return
		}

		isCollection := strings.HasSuffix(r.URL.Path, "/systemMappings")
		key := pathKey(r.URL.Path)

		switch {
		case r.Method == http.MethodPost && isCollection:
			m.postCalls.Add(1)
			body, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(body, &payload)
			key = bodyKey(payload)

			if n := m.post503[key]; n > 0 {
				m.post503[key] = n - 1
				writeResJSON(w, http.StatusServiceUnavailable, map[string]string{"message": "temporary 503"})
				return
			}

			m.mu.Lock()
			if _, exists := m.records[key]; exists {
				m.mu.Unlock()
				writeResJSON(w, http.StatusConflict, map[string]string{"message": "system mapping already exists"})
				return
			}
			m.records[key] = payload
			m.mu.Unlock()
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodGet && !isCollection:
			m.getCalls.Add(1)
			m.mu.Lock()
			rec, ok := m.records[key]
			m.mu.Unlock()
			if !ok {
				writeResJSON(w, http.StatusNotFound, map[string]string{"message": "not found"})
				return
			}
			writeResJSON(w, http.StatusOK, rec)

		case r.Method == http.MethodDelete && !isCollection:
			m.deleteCalls.Add(1)
			if m.delete404 {
				writeResJSON(w, http.StatusNotFound, map[string]string{"message": "already deleted"})
				return
			}
			m.mu.Lock()
			delete(m.records, key)
			m.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

func writeResJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func resilienceProviderConfig(srv *httptest.Server) string {
	return fmt.Sprintf(`
provider "scc" {
  instance_url        = %q
  username            = "testuser"
  password            = "testpassword"
  skip_ssl_validation = true
}
`, srv.URL)
}

func mappingConfig(resourceName, vh, vp, ih, ip, protocol string) string {
	return fmt.Sprintf(`
resource "scc_system_mapping" %q {
  region_host         = "cf.eu12.hana.ondemand.com"
  subaccount          = "9f7390c8-f201-4b2d-b751-04c0a63c2671"
  virtual_host        = %q
  virtual_port        = %q
  internal_host       = %q
  internal_port       = %q
  protocol            = %q
  backend_type        = "abapSys"
  authentication_mode = "NONE"
}
`, resourceName, vh, vp, ih, ip, protocol)
}

// TestResourceSystemMapping_PortValidation_LocatesMappingAndField verifies that
// protocol-aware port validation rejects reserved SIDs with a message that
// names the value and the reserved-SID reason, while legal sapmsSID/sapgwXX
// spellings pass validation and are applied.
func TestResourceSystemMapping_PortValidation_LocatesMappingAndField(t *testing.T) {
	t.Parallel()

	t.Run("reserved SID sapmsSAP rejected with precise diagnostic", func(t *testing.T) {
		mock := newResilienceMock()
		srv := httptest.NewTLSServer(mock.handler())
		defer srv.Close()

		resource.Test(t, resource.TestCase{
			IsUnitTest:               true,
			ProtoV6ProviderFactories: tfutils.GetTestProviders(srv.Client()),
			Steps: []resource.TestStep{
				{
					Config:      resilienceProviderConfig(srv) + mappingConfig("bad_sap", "vh-bad", "sapmsSAP", "ih-bad", "sapmsSAP", "RFC"),
					ExpectError: regexp.MustCompile(`(?is)sapmsSAP.*reserved SAP system ID`),
				},
			},
		})
		assert.Equal(t, int64(0), mock.postCalls.Load(), "validation must block the API call")
	})

	t.Run("reserved SID sapmsSYS on internal port rejected", func(t *testing.T) {
		mock := newResilienceMock()
		srv := httptest.NewTLSServer(mock.handler())
		defer srv.Close()

		resource.Test(t, resource.TestCase{
			IsUnitTest:               true,
			ProtoV6ProviderFactories: tfutils.GetTestProviders(srv.Client()),
			Steps: []resource.TestStep{
				{
					// virtual_port sapgw00 is legal for RFC; the bad internal
					// sapmsSYS is the unique failing field.
					Config:      resilienceProviderConfig(srv) + mappingConfig("bad_sys", "vh-sys", "sapgw00", "ih-sys", "sapmsSYS", "RFC"),
					ExpectError: regexp.MustCompile(`(?is)sapmsSYS.*reserved`),
				},
			},
		})
		assert.Equal(t, int64(0), mock.postCalls.Load(), "validation must block the API call")
	})

	t.Run("legal RFC service names are applied without false positives", func(t *testing.T) {
		mock := newResilienceMock()
		srv := httptest.NewTLSServer(mock.handler())
		defer srv.Close()

		resource.Test(t, resource.TestCase{
			IsUnitTest:               true,
			ProtoV6ProviderFactories: tfutils.GetTestProviders(srv.Client()),
			Steps: []resource.TestStep{
				{
					Config: resilienceProviderConfig(srv) + mappingConfig("good_rfc", "vh-rfc", "sapmsPRD", "ih-rfc", "sapgw00", "RFC"),
					Check: resource.ComposeAggregateTestCheckFunc(
						resource.TestCheckResourceAttr("scc_system_mapping.good_rfc", "virtual_port", "sapmsPRD"),
						resource.TestCheckResourceAttr("scc_system_mapping.good_rfc", "internal_port", "sapgw00"),
						resource.TestCheckResourceAttr("scc_system_mapping.good_rfc", "protocol", "RFC"),
					),
				},
			},
		})
		assert.Eventually(t, func() bool { return mock.postCalls.Load() >= 1 }, 2*time.Second, 20*time.Millisecond)
	})
}

// TestResourceSystemMapping_RetryAndDelete404 verifies the real resource
// retries transient 5xx on create and tolerates 404 on delete.
func TestResourceSystemMapping_RetryAndDelete404(t *testing.T) {
	t.Parallel()

	mock := newResilienceMock()
	key := "vh-retry:9000"
	mock.post503[key] = 2 // first two create POSTs fail with 503
	mock.delete404 = true // the automatic destroy DELETE gets 404

	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()

	resource.Test(t, resource.TestCase{
		IsUnitTest:               true,
		ProtoV6ProviderFactories: tfutils.GetTestProviders(srv.Client()),
		Steps: []resource.TestStep{
			{
				Config: resilienceProviderConfig(srv) + mappingConfig("retry_sm", "vh-retry", "9000", "ih-retry", "9001", "HTTP"),
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr("scc_system_mapping.retry_sm", "virtual_port", "9000"),
					resource.TestCheckResourceAttr("scc_system_mapping.retry_sm", "internal_port", "9001"),
				),
			},
		},
	})

	// Create required 3 POST attempts (2x 503 + success).
	assert.Equal(t, int64(3), mock.postCalls.Load(), "create POST should be retried after 503s")
	assert.GreaterOrEqual(t, mock.getCalls.Load(), int64(1))
	// The destroy path issued a DELETE and the 404 was tolerated (the test
	// framework would have failed the case otherwise).
	assert.Equal(t, int64(1), mock.deleteCalls.Load())
}

// TestResourceSystemMapping_ExistingMappingConvergesOnConflict verifies that a
// create against a server that already holds the mapping (re-run / concurrent
// import) is adopted as converged rather than failing with a conflict.
func TestResourceSystemMapping_ExistingMappingConvergesOnConflict(t *testing.T) {
	t.Parallel()

	mock := newResilienceMock()
	vh, vp := "vh-existing", "sapmsPRD"
	key := vh + ":" + vp
	// Pre-seed the record so the collection POST returns 409.
	mock.mu.Lock()
	mock.records[key] = map[string]any{
		"virtualHost": vh, "virtualPort": vp, "localHost": "ih-existing",
		"localPort": "sapmsPRD", "protocol": "RFC", "backendType": "abapSys",
		"authenticationMode": "NONE",
	}
	mock.mu.Unlock()

	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()

	resource.Test(t, resource.TestCase{
		IsUnitTest:               true,
		ProtoV6ProviderFactories: tfutils.GetTestProviders(srv.Client()),
		Steps: []resource.TestStep{
			{
				Config: resilienceProviderConfig(srv) + mappingConfig("existing_sm", vh, vp, "ih-existing", "sapmsPRD", "RFC"),
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr("scc_system_mapping.existing_sm", "virtual_port", vp),
					resource.TestCheckResourceAttr("scc_system_mapping.existing_sm", "protocol", "RFC"),
				),
			},
		},
	})

	assert.GreaterOrEqual(t, mock.getCalls.Load(), int64(1), "conflict path must reconcile via GET")
	assert.Equal(t, int64(1), mock.postCalls.Load(), "one conflict POST, then reconcile")
}
