package cmd

// firstNonEmpty returns the first non-empty argument, or "" when all are
// empty. It is used to layer explicit flags over environment defaults.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
