package jobs

// This code will subscribe to the jobs topic and record the jobs
// to flat files in the jobs directory.  The files will be named
// with the job id and will contain the job data in jsonL format.

// The jobs directory will be created if it does not exist.

// Jobs will eventuall be stored in triplicate: in the jobs directory on the farmer,
// in the jobs directory on the sprout, and in the jobs directory on
// the cli user's machine. For now, they are only stored farmer-side.
// Jobs can be retrieved from the farmer with the grlx job command.

// Job data expiration is configurable via the joblogttl setting on both the
// farmer (Store.StartReaperCtx) and the sprout (StartSproutReaper).

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gogrlx/grlx/v2/internal/log"
	"github.com/nats-io/nats.go"

	"github.com/gogrlx/grlx/v2/internal/config"
	"github.com/gogrlx/grlx/v2/internal/cook"
)

// Job represents a job

var nc *nats.Conn

// jobLogLocks is a fixed set of striped mutexes serializing writes to a job's
// .jsonl log. Creation records and step completions arrive on two independent
// NATS subscriptions (and thus two goroutines), so appends and placeholder
// merges for the same job must be mutually exclusive to keep every line
// intact. Striping keeps memory bounded: unlike a per-path map it does not
// grow with the number of jobs ever seen.
var jobLogLocks [64]sync.Mutex

func jobFileLock(path string) *sync.Mutex {
	// FNV-1a over the path selects a stripe. Collisions merely serialize two
	// unrelated jobs briefly, which is harmless.
	var h uint32 = 2166136261
	for i := 0; i < len(path); i++ {
		h ^= uint32(path[i])
		h *= 16777619
	}
	return &jobLogLocks[h%uint32(len(jobLogLocks))]
}

func RegisterNatsConn(conn *nats.Conn) {
	nc = conn
	_, err := nc.Subscribe("grlx.cook.*.*", logJobs)
	if err != nil {
		log.Error(err)
	}
	_, err = nc.Subscribe("grlx.sprouts.*.cook", logJobCreation)
	if err != nil {
		log.Error(err)
	}

	// Create the jobs directory if it does not exist
	// this cannot run in init, as the config is not yet loaded
	if _, err := os.Stat(config.JobLogDir); os.IsNotExist(err) {
		log.Noticef("Creating jobs directory %s\n", config.JobLogDir)
		err = os.MkdirAll(config.JobLogDir, 0o700)
		if err != nil {
			log.Error(err)
		}

	} else if err != nil {
		log.Error(err)
	}
}

func logJobCreation(msg *nats.Msg) {
	// Subject: grlx.sprouts.<sproutID>.cook
	tComponents := strings.Split(msg.Subject, ".")
	if len(tComponents) < 4 {
		log.Errorf("unexpected subject format for job creation: %s", msg.Subject)
		return
	}
	sprout := tComponents[2]

	var envelope cook.RecipeEnvelope
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		log.Errorf("failed to unmarshal recipe envelope: %v", err)
		return
	}
	if envelope.JobID == "" {
		return
	}

	// Ensure the sprout directory exists.
	sproutDir := filepath.Join(config.JobLogDir, sprout)
	if err := os.MkdirAll(sproutDir, 0o700); err != nil {
		log.Errorf("failed to create sprout job dir: %v", err)
		return
	}

	jobFile := filepath.Join(sproutDir, fmt.Sprintf("%s.jsonl", envelope.JobID))

	// Serialize creation against step appends for this job: the two records
	// arrive on independent subscriptions and may interleave arbitrarily.
	lock := jobFileLock(jobFile)
	lock.Lock()
	defer lock.Unlock()

	// Write job metadata with invoker info for audit attribution. This is safe
	// even when a creation record arrives after the job reached a cancellation
	// terminal state: metadata is additive, and writeJobMetaIfAbsent never
	// clobbers an existing attribution.
	writeJobMetaIfAbsent(sproutDir, envelope.JobID, envelope.InvokedBy)

	// A creation record that arrives after the job reached a cancellation
	// terminal state must not resurrect it. Step totals stay frozen by the
	// persisted state, so only metadata (written above) still applies.
	if st, _ := readJobState(sproutDir, envelope.JobID); st != nil {
		return
	}

	// Merge "not started" placeholders for any envelope steps that have not
	// already been reported. The job file may already exist because step
	// completions can legitimately arrive before the creation record; in that
	// case we must append rather than truncate, and never create a duplicate
	// record for a step that already has one.
	existing, readErr := readJobFile(jobFile)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		log.Errorf("failed to read existing job file for %s: %v", envelope.JobID, readErr)
		return
	}
	seen := make(map[cook.StepID]bool, len(existing))
	for _, step := range existing {
		seen[step.ID] = true
	}
	var missing []cook.Step
	for _, step := range envelope.Steps {
		if !seen[step.ID] {
			missing = append(missing, step)
		}
	}
	if len(missing) == 0 {
		return
	}

	f, err := os.OpenFile(jobFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Errorf("failed to open job file for %s: %v", envelope.JobID, err)
		return
	}
	defer f.Close()

	if err := writePlaceholderSteps(f, missing); err != nil {
		log.Errorf("failed to write placeholder steps for %s: %v", envelope.JobID, err)
		return
	}
	log.Noticef("job %s created for sprout %s (%d steps)", envelope.JobID, sprout, len(envelope.Steps))
}

// writeJobMetaIfAbsent writes the job's .meta.json unless one already exists,
// so a late creation record cannot clobber invoker attribution.
func writeJobMetaIfAbsent(sproutDir, jid, invokedBy string) {
	if invokedBy == "" {
		return
	}
	metaFile := filepath.Join(sproutDir, fmt.Sprintf("%s.meta.json", jid))
	if _, err := os.Stat(metaFile); err == nil {
		return
	}
	meta := JobMeta{
		JID:       jid,
		InvokedBy: invokedBy,
		CreatedAt: time.Now().UTC(),
	}
	metaData, mErr := json.Marshal(meta)
	if mErr != nil {
		log.Errorf("failed to marshal job metadata for %s: %v", jid, mErr)
		return
	}
	if err := os.WriteFile(metaFile, metaData, 0o640); err != nil {
		log.Errorf("failed to write job metadata for %s: %v", jid, err)
	}
}

func writePlaceholderSteps(writer io.StringWriter, steps []cook.Step) error {
	for _, step := range steps {
		placeholder := cook.StepCompletion{
			ID:               step.ID,
			CompletionStatus: cook.StepNotStarted,
			Started:          time.Now(),
		}
		b, err := json.Marshal(placeholder)
		if err != nil {
			return fmt.Errorf("failed to marshal placeholder step %s: %w", step.ID, err)
		}
		if err := writeFullString(writer, string(b)); err != nil {
			return fmt.Errorf("failed to write placeholder step %s: %w", step.ID, err)
		}
		if err := writeFullString(writer, "\n"); err != nil {
			return fmt.Errorf("failed to terminate placeholder step %s: %w", step.ID, err)
		}
	}

	return nil
}

func writeFullString(writer io.StringWriter, value string) error {
	written, err := writer.WriteString(value)
	if err != nil {
		return err
	}
	if written != len(value) {
		return io.ErrShortWrite
	}

	return nil
}

func logJobs(msg *nats.Msg) {
	// Subscribe to the jobs topic
	tComponents := strings.Split(msg.Subject, ".")
	// subscription topic guaranteed to be in the form grlx.cook.<sprout>.<jid>
	sprout := tComponents[2]
	JID := tComponents[3]

	// Get the completedStep data
	var completedStep cook.StepCompletion
	err := json.Unmarshal(msg.Data, &completedStep)
	if err != nil {
		log.Error(err)
		return
	}
	f := &os.File{}
	// Create the job file
	jobFile := filepath.Join(config.JobLogDir, sprout, fmt.Sprintf("%s.jsonl", JID))
	log.Tracef("Job file: %s\n", jobFile)

	// Serialize with creation-record writes for the same job.
	lock := jobFileLock(jobFile)
	lock.Lock()
	defer lock.Unlock()

	sproutDir := filepath.Dir(jobFile)

	// Once a job has a terminal cancellation state, later step records are
	// recorded nowhere: they must not change the job's status or counters.
	// (Reading and writing under the same per-job lock keeps this check and
	// the append atomic with respect to the cancel handler.)
	if st, _ := readJobState(sproutDir, JID); st != nil {
		log.Tracef("Dropping step %s for %s: job is %s", completedStep.ID, JID, st.Status)
		return
	}

	// A sprout-originated cancellation marker freezes the job even if no
	// cancel request was recorded farmer-side (for example after a restart).
	if string(completedStep.ID) == "cancelled-"+JID {
		existing, _ := readJobFile(jobFile)
		summary := buildSummary(JID, sprout, dedupeSteps(existing))
		frozen := cancelState(JobCancelled, summary)
		frozen.CancelRequestedAt = time.Now().UTC()
		if wErr := writeJobState(sproutDir, JID, frozen); wErr != nil {
			log.Errorf("failed to freeze cancelled job %s: %v", JID, wErr)
		}
		return
	}

	st, err := os.Stat(jobFile)
	if errors.Is(err, os.ErrNotExist) {
		// File does not exist, create it
		err = os.MkdirAll(filepath.Dir(jobFile), 0o700)
		if err != nil {
			log.Error(err)
			return
		}
		f, err = os.Create(jobFile)
		if err != nil {
			log.Error(err)
			return
		}
	} else if err != nil {
		log.Error(err)
		return
	} else if st.IsDir() {
		log.Errorf("job file %s is a directory", jobFile)
		return
	} else {
		// File exists, open it for appending
		f, err = os.OpenFile(jobFile, os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			log.Error(err)
			return
		}
	}

	// Write the job data to the file
	b, err := json.Marshal(completedStep)
	if err != nil {
		log.Error(err)
		f.Close()
		return
	}
	_, err = f.Write(b)
	if err != nil {
		log.Error(err)
		f.Close()
		return
	}
	_, err = f.WriteString("\n")
	if err != nil {
		log.Error(err)
		f.Close()
		return

	}

	// Close the file
	err = f.Close()
	if err != nil {
		log.Error(err)
		return
	}

	// Log the job
	log.Tracef("Job %s received\n", completedStep.ID)
}
