package push

// export_test.go exposes package internals to the external push_test
// integration tests. This file is only compiled during `go test`, so the
// production API surface stays untouched.

// SetRegistryForTest swaps the routing registry used by the server. The
// lifecycle integration tests inject an in-memory adapter implementing the
// same Registry contract instead of the full ingestor.Registry.
func (s *RTMPServer) SetRegistryForTest(r Registry) {
	s.registry = r
}

// RegistryForTest returns the currently wired registry.
func (s *RTMPServer) RegistryForTest() Registry {
	return s.registry
}
