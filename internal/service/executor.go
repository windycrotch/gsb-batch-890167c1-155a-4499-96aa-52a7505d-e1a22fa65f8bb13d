package service

import (
	"context"
	"os/exec"
)

// PackageExecutor runs the actual packaging command for one run. The
// production implementation builds the real gpac command through the same
// GPACCommandBuilder used by the original handler and executes it as an OS
// process. The verification sample injects a real helper process through the
// same interface, so trigger -> dedup -> lifecycle -> execution is a genuine
// call chain rather than a canned return.
type PackageExecutor interface {
	Execute(ctx context.Context, payload StreamPayload) error
}

// GPACPackageExecutor executes the gpac packaging command for a payload.
type GPACPackageExecutor struct {
	commandConfig *CommandConfig
}

// NewGPACPackageExecutor creates the production gpac executor with the
// default transcoding profiles. It has no external dependencies so it can be
// wired directly by fx.
func NewGPACPackageExecutor() *GPACPackageExecutor {
	return &GPACPackageExecutor{commandConfig: NewDefaultCommandConfig()}
}

// Execute builds the gpac command for the payload and runs it with a
// context-aware runner so worker shutdown cancels the child process.
func (e *GPACPackageExecutor) Execute(ctx context.Context, payload StreamPayload) error {
	builder := NewGPACCommandBuilder(e.commandConfig)
	cmd := builder.Build(payload.ID.String(), payload.Address, payload.PlayoutPath, payload.Input)

	cmd.Runner = func(program string, args []string) error {
		process := exec.CommandContext(ctx, program, args...)
		// Surface gpac output in the worker logs instead of swallowing it.
		process.Stdout = newLogWriter("gpac:" + payload.ID.String())
		process.Stderr = newLogWriter("gpac:" + payload.ID.String())

		return process.Run()
	}

	return cmd.Execute()
}
