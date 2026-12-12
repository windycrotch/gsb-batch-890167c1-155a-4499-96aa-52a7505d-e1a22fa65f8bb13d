// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"encoding/json"
	"net/http"
)

// ReadinessChecker is implemented by components that can report whether the
// process is ready to serve traffic.
type ReadinessChecker interface {
	// IsReady returns true when the process is ready. When it is not ready
	// the returned error explains the reason and is included in the probe
	// response body.
	IsReady() (bool, error)
}

// NotFound is a generic handler that writes a NotFound response to the response writer.
func NotFound() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		//nolint:errcheck
		w.Write([]byte(`{"code":404,"message":"not found"}`)) // #nosec G104
	})
}

// Ping is a handler that writes 200 OK to the response writer.
func Ping() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck
		w.Write([]byte(`{"code":200,"message":"ok"}`)) // #nosec G104
	})
}

// Readyz returns an http.Handler that answers readiness probes based on the
// passed ReadinessChecker. It reports 503 while the initial registration load
// has not completed or while the process is shutting down, and 200 only when
// the component is actually able to serve token reviews.
func Readyz(checker ReadinessChecker) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if checker == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			//nolint:errcheck
			w.Write([]byte(`{"code":503,"message":"readiness is not tracked"}`)) // #nosec G104
			return
		}

		ready, err := checker.IsReady()
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			message := "not ready"
			if err != nil {
				message = err.Error()
			}
			writeProbeResponse(w, http.StatusServiceUnavailable, message)
			return
		}

		writeProbeResponse(w, http.StatusOK, "ok")
	})
}

// probeResponse is the JSON body returned by the liveness and readiness
// endpoints.
type probeResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func writeProbeResponse(w http.ResponseWriter, code int, message string) {
	//nolint:errcheck
	w.Write(mustMarshalProbeResponse(probeResponse{Code: code, Message: message}))
}

func mustMarshalProbeResponse(response probeResponse) []byte {
	body, err := json.Marshal(response)
	if err != nil {
		// probeResponse only contains a string and an integer, so this can
		// only fail due to a programming error and never with user input.
		return []byte(`{"code":500,"message":"failed encoding probe response"}`)
	}
	return body
}
