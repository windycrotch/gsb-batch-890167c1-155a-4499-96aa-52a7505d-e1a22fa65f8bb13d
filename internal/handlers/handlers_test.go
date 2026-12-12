// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type fakeChecker struct {
	ready bool
	err   error
}

func (f fakeChecker) IsReady() (bool, error) {
	return f.ready, f.err
}

func TestReadyz(t *testing.T) {
	t.Run("returns 200 when ready", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/readyz", nil)

		Readyz(fakeChecker{ready: true}).ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected status %d, got %d", http.StatusOK, recorder.Code)
		}
		if body := recorder.Body.String(); body != `{"code":200,"message":"ok"}` {
			t.Fatalf("unexpected body %q", body)
		}
	})

	t.Run("returns 503 with the reason when not ready", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/readyz", nil)

		Readyz(fakeChecker{ready: false, err: errors.New("initial load pending")}).ServeHTTP(recorder, request)

		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status %d, got %d", http.StatusServiceUnavailable, recorder.Code)
		}
		if body := recorder.Body.String(); body != `{"code":503,"message":"initial load pending"}` {
			t.Fatalf("unexpected body %q", body)
		}
	})

	t.Run("returns 503 when no checker is wired", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/readyz", nil)

		Readyz(nil).ServeHTTP(recorder, request)

		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status %d, got %d", http.StatusServiceUnavailable, recorder.Code)
		}
		if body := recorder.Body.String(); body != `{"code":503,"message":"readiness is not tracked"}` {
			t.Fatalf("unexpected body %q", body)
		}
	})

	t.Run("always produces valid JSON even with special characters in the reason", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/readyz", nil)

		Readyz(fakeChecker{ready: false, err: errors.New(`bad "reason"`)}).ServeHTTP(recorder, request)

		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status %d, got %d", http.StatusServiceUnavailable, recorder.Code)
		}
		var decoded probeResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("response is not valid JSON: %v", err)
		}
		if decoded.Message != `bad "reason"` {
			t.Fatalf("unexpected decoded message %q", decoded.Message)
		}
	})
}

func TestPing(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/livez", nil)

	Ping().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, recorder.Code)
	}
}
