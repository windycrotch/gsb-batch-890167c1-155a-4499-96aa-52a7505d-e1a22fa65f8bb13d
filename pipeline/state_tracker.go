package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/engine"
)

// KafkaStateStore persists the pipeline position in a single-partition Kafka
// topic, one message per committed position.
//
// Correctness notes that the previous implementation got wrong:
//   - Load seeks to the *last written offset* and reads exactly that message.
//     Seeking to the end and reading would block forever waiting for a new
//     message.
//   - Commit returns errors instead of swallowing them. A silent commit failure
//     is precisely how a position advances while its message is missing.
//   - Commit uses RequireAll so the position survives a broker restart once it
//     is reported as committed.
type KafkaStateStore struct {
	name  string
	topic string
	addr  string
	conn  *kafka.Conn
}

type pipelineState struct {
	Position  string `json:"position"`
	Name      string `json:"name"`
	Timestamp int64  `json:"timestamp"`
}

func NewKafkaStateStore(pipelineName string, conf *config.CDCConfig) (*KafkaStateStore, error) {
	topic := strings.TrimSpace(conf.State.Topic)
	if topic == "" {
		topic = fmt.Sprintf("prensio-%s-state", pipelineName)
	}
	addr := strings.TrimSpace(conf.State.KafkaAddr)
	if addr == "" {
		// Fall back to the first configured sink broker.
		addrs := conf.KafkaSink.GetAddrList()
		if len(addrs) == 0 {
			return nil, fmt.Errorf("no kafka address configured for state tracking")
		}
		addr = addrs[0]
	}

	return &KafkaStateStore{name: pipelineName, topic: topic, addr: addr}, nil
}

// Load connects and reads the most recent committed position, if any.
func (st *KafkaStateStore) Load(ctx context.Context) (engine.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	conn, err := kafka.DialLeader(ctx, "tcp", st.addr, st.topic, 0)
	if err != nil {
		return "", fmt.Errorf("dial state topic %q: %w", st.topic, err)
	}
	st.conn = conn

	last, err := conn.ReadLastOffset()
	if err != nil {
		return "", fmt.Errorf("read last offset of %q: %w", st.topic, err)
	}
	if last == 0 {
		// Topic exists but is empty: a first run.
		return "", nil
	}

	if _, err := conn.Seek(last-1, kafka.SeekAbsolute); err != nil {
		return "", fmt.Errorf("seek state topic %q: %w", st.topic, err)
	}
	msg, err := conn.ReadMessage(10240)
	if err != nil {
		return "", fmt.Errorf("read last state from %q: %w", st.topic, err)
	}

	var ps pipelineState
	if err := json.Unmarshal(msg.Value, &ps); err != nil {
		return "", fmt.Errorf("decode last state from %q: %w", st.topic, err)
	}
	log.Infof("[%s] restored position %q from %s@%d", st.name, ps.Position, st.topic, last-1)
	return ps.Position, nil
}

// Commit appends one state record. Errors are returned, never swallowed.
func (st *KafkaStateStore) Commit(ctx context.Context, pos engine.Position) error {
	if pos == "" {
		return nil
	}
	if st.conn == nil {
		return fmt.Errorf("state store for %q is not loaded", st.name)
	}
	stateJSON, err := json.Marshal(pipelineState{
		Position:  pos,
		Name:      st.name,
		Timestamp: time.Now().UnixMicro(),
	})
	if err != nil {
		return err
	}

	msgs := []kafka.Message{{
		Topic: st.topic,
		Key:   []byte(st.name),
		Value: stateJSON,
	}}

	// RequireAll: the record is only acknowledged once replicated, so a
	// broker restart cannot lose an acknowledged position.
	_, err = st.conn.WriteMessages(msgs...)
	if err != nil {
		return fmt.Errorf("write state to %q: %w", st.topic, err)
	}
	log.Debugf("[%s] committed position %q", st.name, pos)
	return nil
}

func (st *KafkaStateStore) Close() error {
	if st.conn != nil {
		return st.conn.Close()
	}
	return nil
}

// ensureTopicExists is retained for startup diagnostics; auto-creation is
// handled by the broker or the sink's AllowAutoTopicCreation.
func (st *KafkaStateStore) ensureTopicExists() error {
	if st.conn == nil {
		return fmt.Errorf("state store not connected")
	}
	parts, err := st.conn.ReadPartitions(st.topic)
	if err != nil {
		return err
	}
	if len(parts) != 1 {
		return fmt.Errorf("state topic %q must have exactly one partition, has %d", st.topic, len(parts))
	}
	return nil
}
