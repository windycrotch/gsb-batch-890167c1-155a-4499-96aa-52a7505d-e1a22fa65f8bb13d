## CHANGES

### next
  * CHANGED: the GUI now runs every "Start" as an isolated diagnostic session
    with a unique session ID and a per-session ordered event stream
    (`guiserver` package). Starting a new session first cancels and waits for
    the previous session to reach a terminal state, so two rounds of results
    can no longer mix; every WebSocket frame carries `session_id` and a
    monotonic `seq`, plus explicit `session_start`/`session_end` events with
    status (`completed`/`stopped`/`failed`) and a level summary.
  * CHANGED: the WebSocket hub supports any number of concurrent pages with
    per-connection queues and writer goroutines; one slow/dead connection is
    dropped and replayed on reconnect without affecting the others or the
    server. New connections receive the full current session log, or the
    terminal summary of the most recent session, instead of hanging.
  * CHANGED: checks are now cancellation-aware through a session context:
    DNS queries, HTTP/DoH/Path-MTU requests, TCP/UDP port checks, SSH
    handshakes and ping runs abort promptly on Stop (blocked reads are
    unblocked by closing the underlying connection). Fixed the port-filtering
    read deadline being multiplied by seconds instead of milliseconds.
  * FIXED: repeated GUI starts no longer accumulate DNS root servers in the
    package-global server table.
  * FIXED: the GUI WebSocket URL is now derived from the page location (the
    hard-coded `http://localhost:8080` URL broke non-default listen ports and
    the browser's `ws://` scheme requirement); the frontend tracks sessions,
    resets on `session_start`, ignores superseded frames and reconnects with
    backoff and replay.
  * FIXED: opening the browser on Windows no longer fails and exits the
    server; browser-launch failures are logged only. Added `-no-browser` /
    `NETISCOPE_NO_BROWSER`.
  * NEW: automated Go test suites (`guiserver` and `checks`) covering normal
    start/stop and latency budgets, session takeover isolation, 10-connection
    fan-out ordering/losslessness, connection-failure isolation, reconnect
    replay, 20 rapid start/stop cycles, panicking-runner containment and
    cancellation of blocking network calls with local servers; run with
    `scripts/verify.sh` (or `go test ./...`); CI workflow added.

### 0.8.20260323
  * NEW check: simple IPv6 Path MTU checks against RIPE Atlas anchors
  * CHANGED: move root DNS server config to the ini file
  * CHANGED: support "ping is expected to fail" per root server and AF
  * CHANGED: all defined open DNS resolvers are now in one check
  * NEW: added "select all checks" to GUI
	* CHANGED: SSH host key checks can now have multiple keys per host, any match is accepted

### 0.7.20260311
  * NEW check: SSH host key checks
  * CHANGED: package updates (go-bing, dns)
  * CHANGED: restructure check administrations
  * CHANGED: make check stoppable (mostly in the GUI)
  * NEW: add free text filtering in GUI
  * CHANGED: add JSON(L) output in CLI and downloadable in GUI
  * NEW: configureable host:port for server behind the GUI
  * CHANGED: updated Quad9's IP list

### 0.6.20250714
  * CHANGED: run checks asynchronously
  * CHANGED: b-root changed IP addresses
  * NEW: run a specific test only
  * NEW: show progress in verbose mode
  * NEW: GUI (start with `-gui`) based on [https://github.com/robert-kisteleki/mingobingo](mingobingo)
  * NEW: add `-version` to options

### 0.5.20231118
  * updated to go1.21
  * updated packages
  * replace (abandoned) go-ping with pro-bing
  * updated CIDR ranges

### 0.4.20200927
  * updated DoH checks to support RFC8484
  * restructured the DNS measurement code to support the on-the-wire format needed for RFC8484

### 0.4.20200925
  * added a report on how many entries were made in the log, per log level (detail, info, warning, ...)
  * added checks for DoH (DNS over HTTPS)

### 0.3.20200919
  * switched to use go modules for dependencies
  * added a little server tool to reply to UDP or TCP connections
  * added port filtering checks

### 0.2.20200914
  * added dns root servers check (ping, query SOA, query known TLDs, query random TLDs)
  * further unification of local and open resolver check code
  * skip checks for IPv4/IPv6 if no relevant network interfaces are found
    and add `force4` and `force6` parameters to override this

### 0.1.20200723
  * added DNS queries to dns_open_resolvers and refactored to share code with dns_local_resolvers
  * added a "Quick Start" section to docs
  * separate CIDR blocks list from the main config file into a separate one (cidr.ini)
  * make config loading prefer command line parameters, then local directory, then the default location

### 0.0.1.20200505
  * initial release
  * modules: network_interfaces, dns_local_resolvers, dns_open_resolvers (preliminary)
