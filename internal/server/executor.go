package server

import (
	"context"
	"errors"

	"github.com/openchami/magellan/internal/poweractions"
	"github.com/openchami/magellan/pkg/bmc"
	"github.com/openchami/magellan/pkg/service"
	"github.com/stmcginnis/gofish/schemas"
)

// serviceExecutor adapts the shared service.Service to the poweractions
// Executor seam. All BMC I/O stays in the existing service/bmc/power layers;
// this type only translates request and result shapes and forwards the
// dispatch hook.
type serviceExecutor struct {
	svc *service.Service
}

// Compile-time assertion that the adapter satisfies the seam.
var _ poweractions.Executor = (*serviceExecutor)(nil)

func newServiceExecutor(svc *service.Service) *serviceExecutor {
	return &serviceExecutor{svc: svc}
}

// Dispatch carries out the request against the real BMC. The context is owned
// by the poweractions manager (detached from the HTTP request), so client
// cancellation never silently kills an in-flight reset without the manager
// recording an honest verdict.
func (e *serviceExecutor) Dispatch(ctx context.Context, req poweractions.Request, onDispatched func()) (poweractions.Outcome, error) {
	insecure := e.svc.Insecure || req.Insecure

	// Raw Redfish reset type: no vendor-neutral target state exists, so a
	// successful dispatch is always an "issued" outcome.
	if req.ResetType != "" {
		if _, err := e.svc.ResetWithHook(ctx, req.BMC, req.System,
			schemas.ResetType(req.ResetType), onDispatched, insecure); err != nil {
			return poweractions.Outcome{}, classifyDispatchError(err)
		}
		return poweractions.Outcome{Confirmed: false}, nil
	}

	op := bmc.Operation(req.Operation)

	if !req.Wait {
		// Fire-and-forget vendor-neutral operation: record acceptance but do not
		// attempt confirmation.
		if _, err := e.svc.ResetOperationWithHook(ctx, req.BMC, req.System, op, onDispatched, insecure); err != nil {
			return poweractions.Outcome{}, classifyDispatchError(err)
		}
		return poweractions.Outcome{Confirmed: false}, nil
	}

	opts := bmc.DefaultTransitionOptions()
	if req.ConfirmTimeout > 0 {
		opts.Timeout = req.ConfirmTimeout
	}
	// The test/simulation environment polls quickly; the 15s default poll
	// interval would make a 50ms-roundtrip BMC appear to hang. Keep the
	// deadline but poll on a short interval so confirmation tracks reality.
	opts.PollInterval = confirmPollInterval

	res, err := e.svc.PowerTransitionWithHook(ctx, req.BMC, req.System, op, opts, onDispatched, insecure)
	if err != nil {
		// A non-nil error means the reset could not be issued at all; the
		// manager treats that as a rejection when nothing was dispatched.
		return poweractions.Outcome{}, classifyDispatchError(err)
	}
	out := poweractions.Outcome{
		Confirmed:   res.Confirmed(),
		FinalState:  string(res.FinalState),
		Escalated:   res.Escalated,
		EscalatedTo: string(res.EscalatedTo),
	}
	if !res.Confirmed() {
		// Timed-out/unconfirmable transitions are not errors at this layer: the
		// reset was issued. The manager maps Confirmed=false to StatusIssued.
		return out, nil
	}
	return out, nil
}

// classifyDispatchError maps an unsupported-operation failure to its stable
// kind; every other pre-dispatch failure is a generic dispatch error.
func classifyDispatchError(err error) error {
	var unsupported *bmc.ErrUnsupportedOperation
	if errors.As(err, &unsupported) {
		return poweractions.NewDispatchError(poweractions.KindUnsupported, err)
	}
	return poweractions.NewDispatchError(poweractions.KindDispatch, err)
}
