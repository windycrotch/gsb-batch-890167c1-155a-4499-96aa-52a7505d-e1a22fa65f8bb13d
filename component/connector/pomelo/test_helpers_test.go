package pomelo

import (
	"github.com/kudoochui/kudos/component/connector"
	"time"
)

func testOptions() *Options {
	return &Options{
		MaxConnNum:       500,
		MaxMsgLen:        4096,
		HTTPTimeout:      30 * time.Second,
		HeartbeatTimeout: time.Hour, // effectively disable heartbeat expiry in tests
	}
}

func newTestTimers() *connector.Timers {
	t := connector.NewTimer()
	closeSig := make(chan bool, 1)
	go t.RunTimer(closeSig)
	return t
}
