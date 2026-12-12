package checks

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/robert-kisteleki/netiscope/util"
)

const expectedReply = "Netiscope\n"

// CheckPortFiltering checks if outgoing connections to various ports are allowed or not
type PortFilteringCheck struct {
	netiscopeCheckBase
}

// Start executes the port filtering check
func (check *PortFilteringCheck) start() {
	check.netiscopeCheckBase.start()

	targets := util.GetTargetsToPortCheck()
	timeoutMS := util.GetPortFilteringTimeout()
	for _, target := range targets {
		if check.isStopping() {
			return
		}
		for _, af := range [2]string{"4", "6"} {
			if (af == "4" && !util.SkipIPv4()) || (af == "6" && !util.SkipIPv6()) {
				check.checkPortTarget(target, af, timeoutMS)
			}
		}
	}

	check.netiscopeCheckBase.finish()
}

// checkPortTarget exercises one host/port/protocol/address-family combination.
// All blocking operations honor the session context: stopping the session
// closes the connection and aborts an in-flight read within the stop budget.
func (check *PortFilteringCheck) checkPortTarget(target []string, af string, timeoutMS int) {
	network := strings.ToLower(target[2]) + af // {tcp,udp}{4,6}
	address := net.JoinHostPort(target[0], target[1])
	ctx := check.Context()
	timeout := time.Duration(timeoutMS) * time.Millisecond

	check.log(
		LogLevelDetail,
		"PORT_FILTER_IPV"+af+"_DIAL",
		fmt.Sprintf("Connecting to %s:%s on IPv%s %s", target[0], target[1], af, target[2]),
	)

	// try to connect
	conn, err := dialContext(ctx, network, address, timeout)
	if err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_DIAL_ERROR",
			fmt.Sprintf("Error connecting to %s:%s on IPv%s %s: %v", target[0], target[1], af, target[2], err),
		)
		return
	}
	defer conn.Close()

	// Abort a blocked read/write promptly when the session is stopped.
	stopCancelWatch := watchContextClose(ctx, conn)
	defer stopCancelWatch()

	// The configured timeout is in milliseconds; apply it to both I/O
	// directions and never beyond the remaining session deadline.
	if err := conn.SetDeadline(deadlineWithBudget(ctx, timeout)); err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_DEADLINE_ERROR",
			fmt.Sprintf("Error setting deadline for %s:%s on IPv%s %s: %v", target[0], target[1], af, target[2], err),
		)
		return
	}

	// connection successful
	check.log(
		LogLevelInfo,
		"PORT_FILTER_IPV"+af+"_CONN_OK",
		fmt.Sprintf("Connection to %s:%s (%v) was successful on IPv%s %s",
			target[0],
			target[1],
			conn.RemoteAddr().String(),
			af,
			target[2],
		),
	)

	// write & read
	if _, err := fmt.Fprintf(conn, "Netiscope v%s\n", version); err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_WRITE_ERROR",
			fmt.Sprintf("Error writing to %s:%s on IPv%s %s: %v", target[0], target[1], af, target[2], err),
		)
		return
	}
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_READ_ERROR",
			fmt.Sprintf("Error reading from %s:%s on IPv%s %s: %v", target[0], target[1], af, target[2], err),
		)
		return
	}

	// reply check, if enabled
	if util.CheckPortFilteringResponse() {
		if reply == expectedReply {
			check.log(
				LogLevelInfo,
				"PORT_FILTER_IPV"+af+"_RESPONSE_GOOD",
				fmt.Sprintf("Got the expected reply from %s:%s on IPv%s %s", target[0], target[1], af, target[2]),
			)
		} else {
			check.log(
				LogLevelError,
				"PORT_FILTER_IPV"+af+"_RESPONSE_WRONG",
				fmt.Sprintf("Got unexpected reply from %s:%s on IPv%s %s: %+q",
					target[0],
					target[1],
					af,
					target[2],
					reply,
				),
			)
		}
	}
}
