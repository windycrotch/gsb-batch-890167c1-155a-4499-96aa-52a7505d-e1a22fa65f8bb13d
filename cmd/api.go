package cmd

import (
	"log"

	"github.com/dionysia-dev/dionysia/internal/api"
	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/redistore"
	"github.com/dionysia-dev/dionysia/internal/logging"
	"github.com/dionysia-dev/dionysia/internal/queue"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/joho/godotenv"
	"github.com/spf13/cobra"
	"go.uber.org/fx"
)

// apiFxOptions is the fx graph for the Management/Routing API process.
// When inputStore is nil the production Postgres store is wired (db.New +
// db.NewDBInputStore); tests and the dependency-free local path may inject an
// in-memory db.InputStore. The remaining graph - trigger gate, queue
// enqueuer, Redis run lock and dual-bound origin store - is identical.
func apiFxOptions(inputStore db.InputStore) []fx.Option {
	options := []fx.Option{
		fx.Provide(
			config.New,
			logging.New,
			queue.NewClient,
			queue.NewPackageEnqueuer,
			redistore.NewClient,
			fx.Annotate(
				redistore.NewOriginStore,
				fx.As(new(service.OriginStore), new(service.RecordOriginStore)),
			),
			fx.Annotate(
				redistore.NewRunLock,
				fx.As(new(service.RunLock)),
			),
			service.NewPackageMetrics,
			service.NewOriginHandler,
			service.NewNotificationHandler,
		),
		api.Module,
	}

	if inputStore == nil {
		options = append(options, fx.Provide(db.New, db.NewDBInputStore))
	} else {
		store := inputStore
		options = append(options, fx.Provide(func() db.InputStore { return store }))
	}

	return options
}

func NewAPICmd() *cobra.Command {
	return &cobra.Command{
		Use:   "api",
		Short: "Run API server",
		Run: func(*cobra.Command, []string) {
			if err := godotenv.Load(".env"); err != nil {
				log.Println("Could not load env file")
			}

			app := fx.New(apiFxOptions(nil)...)

			app.Run()
		},
	}
}
