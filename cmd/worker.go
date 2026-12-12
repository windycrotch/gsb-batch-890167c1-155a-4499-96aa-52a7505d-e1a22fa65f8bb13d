package cmd

import (
	"log"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/redistore"
	"github.com/dionysia-dev/dionysia/internal/logging"
	"github.com/dionysia-dev/dionysia/internal/queue"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/dionysia-dev/dionysia/internal/task"
	"github.com/joho/godotenv"
	"github.com/spf13/cobra"
	"go.uber.org/fx"
)

// workerFxOptions is the fx graph for the packaging worker process. It shares
// the same Redis run-lock and origin-store keys as the API process, so the
// per-input single-flight gate and token-scoped cleanup work across processes.
func workerFxOptions() []fx.Option {
	return []fx.Option{
		fx.Provide(
			config.New,
			logging.New,
			queue.NewServer,
			redistore.NewClient,
			fx.Annotate(
				redistore.NewOriginStore,
				fx.As(new(service.RecordOriginStore), new(service.OriginStore)),
			),
			fx.Annotate(
				redistore.NewRunLock,
				fx.As(new(service.RunLock)),
			),
			service.NewPackageMetrics,
			fx.Annotate(
				service.NewGPACPackageExecutor,
				fx.As(new(service.PackageExecutor)),
			),
			service.NewPackageRunner,
		),
		fx.Invoke(task.Run),
	}
}

func NewWorker() *cobra.Command {
	return &cobra.Command{
		Use:   "worker",
		Short: "Run worker server",
		Run: func(*cobra.Command, []string) {
			if err := godotenv.Load(".env"); err != nil {
				log.Println("Could not load env file")
			}

			app := fx.New(workerFxOptions()...)

			app.Run()
		},
	}
}
