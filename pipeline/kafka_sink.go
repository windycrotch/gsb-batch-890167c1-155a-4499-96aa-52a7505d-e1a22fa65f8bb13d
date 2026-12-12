package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/engine"
)

// CDCKafkaSink adapts kafka-go's synchronous Writer to engine.Sink.
//
// RequiredAcks is RequireAll so a write only succeeds once every in-sync
// replica has it. That is what makes "position advances => message is
// retrievable" hold across a broker restart: a leader-only ack can be lost when
// the leader fails before replicating.
type CDCKafkaSink struct {
	w *kafka.Writer

	// Retry/backoff now live in the engine, so the Writer itself must not retry
	// silently: an attempt must either succeed or return.
}

func NewCDCKafkaSink(conf *config.KafkaSink) *CDCKafkaSink {
	addrs := conf.GetAddrList()
	w := &kafka.Writer{
		Addr:         kafka.TCP(addrs...),
		RequiredAcks: kafka.RequireAll,
		// Disable the Writer's own retry loop; the engine owns the retry budget
		// and the terminal-failure decision.
		MaxAttempts:            1,
		AllowAutoTopicCreation: true,
		BatchTimeout:           2 * time.Millisecond,
		BatchBytes:             int64(batchBytes(conf)),
		WriteBackoffMin:        5 * time.Millisecond,
		WriteBackoffMax:        50 * time.Millisecond,
	}
	return &CDCKafkaSink{w: w}
}

func batchBytes(conf *config.KafkaSink) int64 {
	if conf.BatchSizeBytes > 0 {
		return int64(conf.BatchSizeBytes)
	}
	return 10240
}

func (k *CDCKafkaSink) Write(ctx context.Context, msgs []engine.Outbound) error {
	kmsgs := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		kmsgs = append(kmsgs, kafka.Message{
			Topic: m.Topic,
			Key:   m.Key,
			Value: m.Value,
		})
	}
	if err := k.w.WriteMessages(ctx, kmsgs...); err != nil {
		return fmt.Errorf("kafka write: %w", err)
	}
	return nil
}

func (k *CDCKafkaSink) Close() error { return k.w.Close() }
