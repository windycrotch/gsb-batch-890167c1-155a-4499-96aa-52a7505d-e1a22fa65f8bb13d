package mysql_source

import (
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/siddontang/go-log/log"
	cdc "github.com/vnvo/prensio/pipeline/cdc_event"
)

// eventHandler converts canal callbacks into engine events.
//
// The key invariant is transaction atomicity of the resume token. Row events for
// one transaction share a single GTID; committing that GTID after the first row
// would let a crash skip the rest of the transaction. Instead:
//
//   - row events carry no Position (they are delivered but not committed),
//   - OnXID emits a payload-free CommitOnly event carrying the transaction's
//     GTID, which the engine commits only after every row was delivered.
type eventHandler struct {
	source *MySQLBinlogSource

	mu       sync.Mutex
	txnGTID  *mysql.GTIDSet // GTID of the transaction currently being read
}

func (h *eventHandler) OnRotate(header *replication.EventHeader, e *replication.RotateEvent) error {
	pos := mysql.Position{Name: string(e.NextLogName), Pos: uint32(e.Position)}
	log.Debugf("OnRotate. Name: %s, Position: %d", pos.Name, pos.Pos)
	return nil
}

func (h *eventHandler) OnTableChanged(header *replication.EventHeader, schema, table string) error {
	log.Debugf("OnTableChanged. table: %s, schema: %s", schema, table)
	return nil
}

func (h *eventHandler) OnDDL(header *replication.EventHeader, nextPos mysql.Position, _ *replication.QueryEvent) error {
	log.Debugf("OnDDL. nextPos: %s", nextPos)
	return nil
}

// OnXID marks the end of a transaction: every row event for txnGTID has been
// emitted, so it is now safe to advance the committed position to txnGTID.
func (h *eventHandler) OnXID(header *replication.EventHeader, nextPos mysql.Position) error {
	h.mu.Lock()
	gtid := h.txnGTID
	h.txnGTID = nil
	h.mu.Unlock()

	if gtid == nil {
		return nil
	}
	h.emit(cdc.CDCEvent{
		Position:   (*gtid).String(),
		CommitOnly: true,
		Meta:       cdc.CDCEventMeta{Pipeline: h.source.config.Name},
	})
	return nil
}

func (h *eventHandler) OnGTID(header *replication.EventHeader, gtid mysql.GTIDSet) error {
	log.Debugf("OnGTID. %s", gtid.String())
	h.mu.Lock()
	h.txnGTID = &gtid
	h.mu.Unlock()
	return nil
}

func (h *eventHandler) OnRow(e *canal.RowsEvent) error {
	ev := cdc.NewCDCEvent(e, h.currentGTID())
	ev.Meta.Pipeline = h.source.config.Name
	ev.EnqueuedAt = time.Now()
	h.emit(ev)
	return nil
}

func (h *eventHandler) currentGTID() *mysql.GTIDSet {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.txnGTID
}

// emit delivers to the engine unless the source is stopping.
func (h *eventHandler) emit(ev cdc.CDCEvent) {
	select {
	case h.source.eventCh <- ev:
	case <-h.source.stopCh:
	}
}

func (h *eventHandler) String() string { return "PrensioMySQLEventHandler" }

func (h *eventHandler) OnPosSynced(header *replication.EventHeader, pos mysql.Position, set mysql.GTIDSet, force bool) error {
	log.Debugf("OnPosSynced. pos=%v, set=%v, force=%v", pos, set, force)
	return nil
}
