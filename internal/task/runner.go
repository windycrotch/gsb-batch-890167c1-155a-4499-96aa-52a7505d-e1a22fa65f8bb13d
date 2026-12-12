package task

import (
	"context"
	"log"

	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/hibiken/asynq"
	"go.uber.org/fx"
)

// Run registers the package task handler on the asynq server. The handler is
// the same PackageRunner lifecycle used by the in-process verification queue,
// so dedup, origin write/verify and token-scoped cleanup behave identically
// in production and in the repeatable sample.
func Run(lc fx.Lifecycle, srv *asynq.Server, runner *service.PackageRunner) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			mux := asynq.NewServeMux()
			mux.HandleFunc(service.TypeStreamPackage, runner.HandleAsynq)

			go func() {
				if err := srv.Run(mux); err != nil {
					log.Fatalf("Could not start server: %s\n", err)
				}
			}()

			return nil
		},
		OnStop: func(context.Context) error {
			srv.Shutdown()
			return nil
		},
	})
}
