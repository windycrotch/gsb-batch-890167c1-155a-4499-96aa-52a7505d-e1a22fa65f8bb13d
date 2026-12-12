package guiserver

import (
	"context"

	"github.com/robert-kisteleki/netiscope/checks"
	"github.com/robert-kisteleki/netiscope/util"
)

// NewCheckRunner returns the production Runner that executes the configured
// Netiscope checks inside a session. The GUI request's IPv4/IPv6 toggles are
// applied to the util configuration layer for the duration of the session.
func NewCheckRunner(version string) Runner {
	checks.SetVersion(version)
	return func(ctx context.Context, req RunnerRequest, emit func(checks.ResultItem)) error {
		util.SetGuiMode(true)
		util.GuiIPv4 = req.IPv4
		util.GuiIPv6 = req.IPv6

		// Mirror the administrative notes emitted by the CLI entry point.
		if util.SkipIPv4() {
			emit(checks.NewFinding("admin", checks.LogLevelAdmin, "SKIP_IPV4", "IPv4 checks are disabled"))
		}
		if util.SkipIPv6() {
			emit(checks.NewFinding("admin", checks.LogLevelAdmin, "SKIP_IPV6", "IPv6 checks are disabled"))
		}

		checks.RunSession(ctx, req.Checks, emit)
		return nil
	}
}
