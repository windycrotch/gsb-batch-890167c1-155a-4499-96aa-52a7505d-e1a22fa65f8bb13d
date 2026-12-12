package checks

import (
	"context"
	"fmt"
	"github.com/robert-kisteleki/netiscope/util"
	"runtime"
	"strings"
	"sync"
)

func init() {
	AllResults = make(chan ResultItem)
}

type NetiscopeCheck interface {
	configure()
	start()
	stop()
	log(level LogLevelType, mnemonic string, details string)
	finish()
	getNameAsMnemonic() string
}

// checkState holds the per-execution state of a check. A fresh state is
// created for every diagnostic session so that two overlapping sessions can
// never share (or clear) each other's stop flags or event sink.
type checkState struct {
	ctx      context.Context
	emit     func(ResultItem)
	mu       sync.Mutex
	stopping bool
	running  bool
}

type netiscopeCheckBase struct {
	name  string
	state *checkState
}

// ensureState returns the execution state, allocating one for checks that are
// used outside of a RunSession (for example the global AdminCheck).
func (check *netiscopeCheckBase) ensureState() *checkState {
	if check.state == nil {
		check.state = &checkState{}
	}
	return check.state
}

// bindSession attaches the session cancellation context and the session's
// result emitter to the check. It must be called before configure/start.
// A nil emitter means findings are written to the global AllResults channel
// (the CLI path).
func (check *netiscopeCheckBase) bindSession(ctx context.Context, emit func(ResultItem)) {
	st := check.ensureState()
	st.ctx = ctx
	st.emit = emit
}

// Context returns the cancellation context of the session this check belongs
// to. It never returns nil.
func (check *netiscopeCheckBase) Context() context.Context {
	if st := check.state; st != nil && st.ctx != nil {
		return st.ctx
	}
	return context.Background()
}

// isStopping reports whether the check has been asked to stop (via stop()) or
// its session context has been canceled.
func (check *netiscopeCheckBase) isStopping() bool {
	st := check.state
	if st == nil {
		return false
	}
	st.mu.Lock()
	stopping := st.stopping
	st.mu.Unlock()
	if stopping {
		return true
	}
	select {
	case <-check.Context().Done():
		return true
	default:
		return false
	}
}

func (check *netiscopeCheckBase) configure() {
	check.log(
		LogLevelDetail,
		check.getNameAsMnemonic()+"_CONFIGURE",
		"Configuring check",
	)
}

func (check *netiscopeCheckBase) start() {
	check.log(
		LogLevelInfo,
		check.getNameAsMnemonic()+"_START",
		"Starting check",
	)
	st := check.ensureState()
	st.mu.Lock()
	st.running = true
	st.mu.Unlock()
}

func (check *netiscopeCheckBase) stop() {
	st := check.ensureState()
	st.mu.Lock()
	wasRunning := st.running
	if wasRunning {
		st.stopping = true
	}
	st.mu.Unlock()
	if wasRunning {
		check.log(
			LogLevelInfo,
			check.getNameAsMnemonic()+"_STOP",
			"Trying to stop the check",
		)
	}
}

func (check *netiscopeCheckBase) log(
	level LogLevelType,
	mnemonic string,
	details string,
) {
	item := NewFinding(check.name, level, mnemonic, details)
	if st := check.state; st != nil && st.emit != nil {
		st.emit(item)
		return
	}
	AllResults <- item
}

func (check *netiscopeCheckBase) finish() {
	check.log(
		LogLevelInfo,
		check.getNameAsMnemonic()+"_FINISH",
		"Finished",
	)
	st := check.ensureState()
	st.mu.Lock()
	st.running = false
	st.mu.Unlock()
}

func (check *netiscopeCheckBase) getNameAsMnemonic() string {
	return strings.ToUpper(check.name)
}

// what checks are available
var knownChecks []string = []string{
	"network_interfaces",
	"dns_local_resolvers",
	"dns_open_resolvers",
	"dns_root_servers",
	"port_filtering",
	"doh_providers",
	"ssh_host_keys",
	"path_mtu",
}

// activeRun tracks the most recent run so the legacy Stop() entry point can
// cancel its context and signal every check. The GUI session manager uses
// its own per-session contexts instead.
var (
	activeRunMu     sync.Mutex
	activeRunCancel context.CancelFunc
	activeChecks    []NetiscopeCheck
)

var version string

// sessionBinder is implemented by every concrete check (through the embedded
// netiscopeCheckBase). It is asserted via an interface rather than added to
// the exported NetiscopeCheck interface to keep that interface stable.
type sessionBinder interface {
	bindSession(context.Context, func(ResultItem))
}

// RunSession executes the given checks as one isolated session. Every finding
// is handed to emit when non-nil; otherwise findings are sent to the global
// AllResults channel (CLI mode). The call blocks until all check goroutines
// have returned; a check that panics is contained and reported instead of
// taking down the process.
func RunSession(ctx context.Context, checksToDo []string, emit func(ResultItem)) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	started := make([]NetiscopeCheck, 0, len(checksToDo))
	for i := range checksToDo {
		checkName := checksToDo[i]
		check, found := initializeCheckByName(checkName)
		if !found {
			emitFinding(emit, NewFinding("admin", LogLevelAdmin, "NO_SUCH_CHECK", fmt.Sprintf("No such check: %s", checkName)))
			continue
		}

		if binder, ok := check.(sessionBinder); ok {
			binder.bindSession(ctx, emit)
		}
		check.configure()

		wg.Add(1)
		started = append(started, check)
		go func(c NetiscopeCheck, name string) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					emitFinding(emit, NewFinding(
						"admin",
						LogLevelError,
						"CHECK_PANIC",
						fmt.Sprintf("Check %s panicked and was stopped: %v", name, r),
					))
				}
			}()
			c.start()
		}(check, checkName)
	}

	activeRunMu.Lock()
	activeRunCancel = cancel
	activeChecks = started
	activeRunMu.Unlock()
	defer func() {
		activeRunMu.Lock()
		activeRunCancel = nil
		activeChecks = nil
		activeRunMu.Unlock()
	}()

	wg.Wait()
}

// emitFinding delivers one finding to the session emitter or, in CLI mode,
// to the global results channel.
func emitFinding(emit func(ResultItem), item ResultItem) {
	if emit != nil {
		emit(item)
		return
	}
	AllResults <- item
}

// ExecuteChecks runs all the defined checks in CLI mode.
func ExecuteChecks(checksToDo []string) {
	if len(checksToDo) == 0 {
		AdminCheck.log(LogLevelWarning, "NO_CHECKS", "No checks defined")
		return
	}
	RunSession(context.Background(), checksToDo, nil)
}

func PrintResults() {
	jsonFormat := util.UseJSONFormat()
	levelCounter := make([]int, 7)
	for data := range AllResults {
		PrintResultItem(data, jsonFormat)
		levelCounter[data.Level]++
	}

	summary := fmt.Sprintf(
		"DETAIL=%d,INFO=%d,WARNING=%d,ERROR=%d",
		levelCounter[LogLevelDetail],
		levelCounter[LogLevelInfo],
		levelCounter[LogLevelWarning],
		levelCounter[LogLevelError],
	)
	PrintResultItem(NewFinding("admin", LogLevelAdmin, "SUMMARY", summary), jsonFormat)
}

func initializeCheckByName(name string) (NetiscopeCheck, bool) {
	data := netiscopeCheckBase{name: name}
	var check NetiscopeCheck
	switch name {
	case "network_interfaces":
		check = &NetworkInterfacesCheck{netiscopeCheckBase: data}
	case "dns_local_resolvers":
		check = &DNSLocalResolversCheck{netiscopeCheckBase: data}
	case "dns_open_resolvers":
		check = &DNSOpenResolverCheck{netiscopeCheckBase: data}
	case "dns_root_servers":
		check = &DNSRootServersCheck{netiscopeCheckBase: data}
	case "port_filtering":
		check = &PortFilteringCheck{netiscopeCheckBase: data}
	case "doh_providers":
		check = &DNSOverHTTPSProvidersCheck{netiscopeCheckBase: data}
	case "ssh_host_keys":
		check = &SSHHostKeysCheck{netiscopeCheckBase: data}
	case "path_mtu_http":
		check = &PathMTUHTTPCheck{netiscopeCheckBase: data}
	default:
		return nil, false
	}
	return check, true
}

func Start(ver string) {
	version = ver
	AdminCheck.log(LogLevelAdmin, "START", fmt.Sprintf("Started (version %s, %s)", version, runtime.Version()))
}

// SetVersion records the build version used in check protocol strings (for
// example the port-filtering greeting). The GUI session path uses this instead
// of Start, whose administrative START finding is delivered through the
// CLI-only global result channel.
func SetVersion(ver string) {
	version = ver
}

func Finish(closeChannel bool) {
	AdminCheck.log(LogLevelAdmin, "FINISH", "Finished")
	if closeChannel {
		close(AllResults)
	}
}

func Stop() {
	AdminCheck.log(LogLevelAdmin, "STOP", "Stopping checks")

	activeRunMu.Lock()
	cancel := activeRunCancel
	checksToStop := append([]NetiscopeCheck(nil), activeChecks...)
	activeRunMu.Unlock()

	// Canceling the run context unblocks context-aware network calls and
	// makes every check's isStopping() report true even between loop points.
	if cancel != nil {
		cancel()
	}
	for _, check := range checksToStop {
		check.stop()
	}
}

// CheckIPForNetwork makes log entries about an IP being in a network's CIDR list
func CheckIPForNetwork(
	check *netiscopeCheckBase,
	ip string,
	network string,
	checkCDN bool,
	logExtra string,
) {
	contains, err := util.IsIPInNetworkCIDRBlock(ip, network)
	switch {
	case err != nil:
		check.log(
			LogLevelError,
			"NETWORK_CIDR_CONFIG_ERROR",
			fmt.Sprintf("CIDR block list is unknown for %s (IP: %v)", network, ip),
		)
	case contains:
		check.log(
			LogLevelInfo,
			"NETWORK_CIDR_OK",
			fmt.Sprintf("The IP %s is in the CIDR block list for %s%s", ip, network, logExtra),
		)
	case !contains && !checkCDN:
		check.log(
			LogLevelError,
			"NETWORK_CIDR_NOT_OK",
			fmt.Sprintf("The IP %s is not in the CIDR block list for %s%s", ip, network, logExtra),
		)
	case !contains && checkCDN:
		// second try: check if it's hosted on a known CDN
		cdn, err := util.IsIpInCDNCIDRBlock(ip)
		switch {
		case err != nil:
			check.log(
				LogLevelError,
				"NETWORK_CIDR_UNKNOWN_CDN",
				err.Error(),
			)
		case cdn == "":
			check.log(
				LogLevelError,
				"NETWORK_CIDR_NOT_OK",
				fmt.Sprintf("The IP %s is not in the CIDR block list for %s%s", ip, network, logExtra),
			)
		default:
			check.log(
				LogLevelWarning,
				"NETWORK_CIDR_IN_CDN",
				fmt.Sprintf("The IP %s is in not in the the CIDR block list for %s but it is in the CDN %s%s", ip, network, cdn, logExtra),
			)
		}
	}
}
