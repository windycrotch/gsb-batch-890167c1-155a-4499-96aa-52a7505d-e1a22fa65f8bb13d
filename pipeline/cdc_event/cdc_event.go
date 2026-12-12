package cdc_event

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
)

type CDCEvent struct {
	gtid   *mysql.GTIDSet
	raw    *canal.RowsEvent
	Schema string                   `json:"schema"`
	Table  string                   `json:"table"`
	Action string                   `json:"action"`
	Before []map[string]interface{} `json:"before"`
	After  []map[string]interface{} `json:"after"`
	Meta   CDCEventMeta             `json:"meta"`
	Kafka  KafkaMeta                `json:"kafka"`

	// Position is the source-defined resume token for this change. It is not
	// part of the downstream payload; the engine commits it only after the
	// change has been delivered (or deliberately dropped). An empty Position
	// means "do not commit after this change".
	Position string `json:"-"`

	// CommitOnly marks a change that carries no payload but advances the
	// position at a safe boundary. The MySQL source emits one at the end of
	// each transaction so a crash mid-transaction replays the whole
	// transaction instead of skipping its tail.
	CommitOnly bool `json:"-"`

	// EnqueuedAt is set by the source at the moment the change enters the
	// processing queue. It lets an observer measure end-to-end latency
	// (enqueue -> delivered) rather than only the transform/write slice.
	EnqueuedAt time.Time `json:"-"`
}

type CDCEventMeta struct {
	Timestamp int64  `json:"timestamp"`
	Pipeline  string `json:"pipeline"`
}

type KafkaMeta struct {
	Topic string `json:"topic"`
	Key   string `json:"key"`
}

func NewCDCEvent(rawEvent *canal.RowsEvent, gtid *mysql.GTIDSet) CDCEvent {
	cdcEvent := CDCEvent{
		gtid:   gtid,
		raw:    rawEvent,
		Schema: rawEvent.Table.Schema,
		Table:  rawEvent.Table.Name,
		Action: rawEvent.Action,
		Before: nil,
		After:  nil,
		Meta:   CDCEventMeta{time.Now().UnixMicro(), "test-pipeline"},
		Kafka: KafkaMeta{
			Topic: "",
			Key:   "",
		},
		EnqueuedAt: time.Now(),
	}

	switch cdcEvent.Action {
	case "insert":
		cdcEvent.handleInsert()
	case "update":
		cdcEvent.handleUpdate()
	case "delete":
		cdcEvent.handleDelete()
	}

	cdcEvent.setKafkaTopicKey()

	return cdcEvent
}

// NewEvent builds a CDCEvent without a binlog row event. It exists so the
// processing engine and its local acceptance suite can construct changes
// without a MySQL/canal dependency. Production events are always built by
// NewCDCEvent from a real canal row event.
func NewEvent(
	schema, table, action string,
	before, after []map[string]interface{},
	kafka KafkaMeta,
	pipeline string,
) CDCEvent {
	if before == nil {
		before = []map[string]interface{}{}
	}
	if after == nil {
		after = []map[string]interface{}{}
	}
	if kafka.Topic == "" {
		kafka.Topic = fmt.Sprintf("%s.%s", schema, table)
	}
	if kafka.Key == "" {
		kafka.Key = kafka.Topic
	}

	return CDCEvent{
		Schema: schema,
		Table:  table,
		Action: action,
		Before: before,
		After:  after,
		Meta: CDCEventMeta{
			Timestamp: time.Now().UnixMicro(),
			Pipeline:  pipeline,
		},
		Kafka: kafka,
	}
}

func (e *CDCEvent) setKafkaTopicKey() {
	e.Kafka.Topic = fmt.Sprintf("%s.%s", e.Schema, e.Table)
	if len(e.raw.Table.PKColumns) == 0 {
		e.Kafka.Key = e.Kafka.Topic
	} else {
		kafkaKey := []string{}
		valSource := e.Before
		if e.Action == "insert" {
			valSource = e.After
		}

		for _, pk := range e.raw.Table.PKColumns {
			colName := e.raw.Table.Columns[pk].Name
			kafkaKey = append(kafkaKey, valSource[0][colName].(string))
		}

		e.Kafka.Key = strings.Join(kafkaKey, ".")
	}

	log.Debugf("setKafkaTopicKey: key=%s, topic=%s", e.Kafka.Key, e.Kafka.Topic)
}

func (e *CDCEvent) handleInsert() {

	e.After = make([]map[string]interface{}, len(e.raw.Rows))

	for i, row := range e.raw.Rows {
		e.After[i] = make(map[string]interface{})

		for col_idx := range e.raw.Table.Columns {
			col := e.raw.Table.Columns[col_idx]
			e.After[i][col.Name] = getColValue(&col, row[col_idx])
		}

	}

}

func (e *CDCEvent) handleDelete() {

	e.Before = make([]map[string]interface{}, len(e.raw.Rows))

	for i, row := range e.raw.Rows {
		e.Before[i] = make(map[string]interface{})

		for col_idx := range e.raw.Table.Columns {
			col := e.raw.Table.Columns[col_idx]
			e.Before[i][col.Name] = getColValue(&col, row[col_idx])
		}

	}

}

func (e *CDCEvent) handleUpdate() {

	rows := e.raw.Rows

	e.Before = make([]map[string]interface{}, 0)
	e.After = make([]map[string]interface{}, 0)

	for i := 0; i < len(rows); i += 2 {
		before := make(map[string]interface{})
		after := make(map[string]interface{})

		for col_idx := range e.raw.Table.Columns {
			col := e.raw.Table.Columns[col_idx]

			before[col.Name] = getColValue(&col, rows[i][col_idx])
			after[col.Name] = getColValue(&col, rows[i+1][col_idx])
		}

		e.Before = append(e.Before, before)
		e.After = append(e.After, after)

	}
}

func (e *CDCEvent) ToJson() (string, error) {
	ej, err := json.Marshal(e)

	if err != nil {
		return "", err
	}

	return string(ej), nil
}

func (e *CDCEvent) String() string {
	if e.raw == nil {
		return fmt.Sprintf(
			"CDC Event:\n\tGTID=%s\n\tschema.table=%s.%s, action=%s",
			e.GetGTID(), e.Schema, e.Table, e.Action,
		)
	}

	cols := []string{}
	for _, c := range e.raw.Table.Columns {
		cols = append(cols, fmt.Sprintf("%s (%s)", c.Name, c.RawType))
	}
	return fmt.Sprintf(
		"CDC Event:\n\tGTID=%s\n\tschema.table=%s, pos=%d,\n\tcolumns=%s",
		*e.gtid,
		e.raw.Table.String(),
		e.raw.Header.LogPos,
		strings.Join(cols, ", "),
	)
}

func (e *CDCEvent) GetGTID() string {
	if e.gtid == nil {
		return e.Position
	}
	gtid := *e.gtid
	return gtid.String()
}
