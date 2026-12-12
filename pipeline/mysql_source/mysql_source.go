package mysql_source

import (
	"context"
	"sync"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	cdc "github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/engine"
)

// MySQLBinlogSource adapts go-mysql's canal to the engine.Source contract.
//
// Position semantics: the resume token is a MySQL GTID set. A transaction is
// only committed once canal reports its XID, i.e. once every row event of the
// transaction has been handed to the engine. A crash in the middle of a
// transaction therefore restarts from the previous transaction boundary and
// replays the whole transaction instead of skipping its tail.
type MySQLBinlogSource struct {
	config  *config.MySQLSourceConfig
	canal   *canal.Canal
	eventCh chan cdc.CDCEvent
	stopCh  chan struct{}
	done    chan struct{}

	mu     sync.Mutex
	err    error
	closed bool
	once   sync.Once
}

// NewMySQLBinlogSource builds the source. No network I/O happens until Open.
func NewMySQLBinlogSource(conf *config.CDCConfig) (*MySQLBinlogSource, error) {
	c, err := canal.NewCanal(canalConfig(conf))
	if err != nil {
		return nil, err
	}

	// A buffered channel lets the binlog reader run slightly ahead of the
	// engine without unbounded memory growth.
	ch := make(chan cdc.CDCEvent, 256)
	src := &MySQLBinlogSource{
		config:  &conf.Mysql,
		canal:   c,
		eventCh: ch,
		stopCh:  make(chan struct{}),
		done:    make(chan struct{}),
	}
	c.SetEventHandler(&eventHandler{source: src})
	return src, nil
}

func canalConfig(conf *config.CDCConfig) *canal.Config {
	c := canal.NewDefaultConfig()
	c.Addr = conf.Mysql.Addr
	c.User = conf.Mysql.User
	c.Password = conf.Mysql.Pass
	c.Charset = "utf8"
	c.Flavor = "mysql"
	c.ServerID = conf.Mysql.ServerId
	c.MaxReconnectAttempts = 5
	c.Dump.ExecutionPath = ""
	c.Dump.DiscardErr = false
	c.Dump.SkipMasterData = true
	return c
}

// Open starts the binlog reader. from is the last committed GTID set (possibly
// empty on a first run).
func (mys *MySQLBinlogSource) Open(ctx context.Context, from engine.Position) error {
	go func() {
		defer close(mys.done)
		defer close(mys.eventCh)

		var runErr error
		if from != "" {
			set, err := mysql.ParseGTIDSet("mysql", from)
			if err != nil {
				mys.setErr(err)
				return
			}
			log.Infof("[%s] starting binlog reader after GTID=%s", mys.config.Name, from)
			runErr = mys.canal.StartFromGTID(set)
		} else {
			log.Infof("[%s] starting binlog reader from the earliest available position", mys.config.Name)
			runErr = mys.canal.Run()
		}

		if runErr != nil {
			log.Errorf("[%s] binlog reader stopped: %v", mys.config.Name, runErr)
			mys.setErr(runErr)
		}
	}()

	// On stop, close canal so the blocking read loop returns and the channel is
	// closed by the goroutine above.
	go func() {
		select {
		case <-ctx.Done():
		case <-mys.stopCh:
		}
		mys.canal.Close()
	}()

	return nil
}

func (mys *MySQLBinlogSource) Events() <-chan cdc.CDCEvent { return mys.eventCh }

func (mys *MySQLBinlogSource) Err() error {
	mys.mu.Lock()
	defer mys.mu.Unlock()
	return mys.err
}

func (mys *MySQLBinlogSource) setErr(err error) {
	mys.mu.Lock()
	if mys.err == nil {
		mys.err = err
	}
	mys.mu.Unlock()
}

func (mys *MySQLBinlogSource) Close() error {
	mys.once.Do(func() {
		close(mys.stopCh)
		mys.canal.Close()
	})
	// Wait for the reader goroutine only if Open was called.
	select {
	case <-mys.done:
	default:
	}
	return nil
}

func (mys *MySQLBinlogSource) Query(query string) (*mysql.Result, error) {
	return mys.canal.Execute(query)
}
