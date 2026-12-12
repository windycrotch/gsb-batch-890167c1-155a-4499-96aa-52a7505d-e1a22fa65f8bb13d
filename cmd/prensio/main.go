package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/siddontang/go-log/log"
	"github.com/urfave/cli/v2"
	"github.com/vnvo/prensio/pipeline"
)

func main() {
	app := &cli.App{
		Name:        "prensio",
		HelpName:    "prensio",
		Usage:       "a CDC tool for mysql and kafka with flexible transfomations",
		Description: "a change data capture tool for mysql and kafka. It can apply a user supplied transformer logic on each event.",
		Commands: []*cli.Command{
			{
				Name:  "run",
				Usage: "start the cdc pipeline(s) using provided configurations",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "conf",
						Value:   "/etc/prensio/default-pipeline.toml",
						Aliases: []string{"c"},
						EnvVars: []string{"PRENSIO_PIPELINE_CONF"},
						Usage:   "configuration `FILE` for the pipline",
					},
				},
				Action: func(cCtx *cli.Context) error {
					return run(cCtx.String("conf"))
				},
			},
		},
	}

	if err := app.Run(os.Args); err != nil {
		log.Errorf("%v", err)
		os.Exit(1)
	}
}

func run(cfgPath string) error {
	initLogger()
	log.Infof("conf: %s", cfgPath)

	pm, err := pipeline.NewPipelineManager(cfgPath)
	if err != nil {
		return err
	}

	// SIGINT/SIGTERM trigger a graceful shutdown: stop pulling new changes,
	// drain in-flight ones within the pipeline's grace budget, then close
	// resources.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return pm.Start(ctx)
}

func initLogger() {
	logLevel, ok := os.LookupEnv("LOG_LEVEL")
	if !ok {
		logLevel = "info"
	}
	log.SetLevelByName(logLevel)
}
