package pipeline

import (
	"context"
	"sync"

	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
)

// PipelineManager owns a set of independent pipelines. Pipelines share nothing
// (no channel, no state store, no wait group) so a failure in one cannot stop
// another from advancing its position.
type PipelineManager struct {
	pipelines []*CDCPipeline
	cdcConfs  []config.CDCConfig
}

func NewPipelineManager(confPath string) (*PipelineManager, error) {
	log.Infof("loading cfg files from '%s'", confPath)
	cdcConfs, err := config.NewCDCConfigList(confPath)
	if err != nil {
		return nil, err
	}
	return &PipelineManager{cdcConfs: cdcConfs}, nil
}

// Pipelines exposes the constructed pipelines (available after Start).
func (pm *PipelineManager) Pipelines() []*CDCPipeline { return pm.pipelines }

// Start builds every configured pipeline and runs them until ctx is cancelled
// or all of them stop. A construction failure for one pipeline is logged and
// does not prevent the others from running.
func (pm *PipelineManager) Start(ctx context.Context) error {
	var wg sync.WaitGroup

	for i := range pm.cdcConfs {
		conf := pm.cdcConfs[i]
		p, err := NewCDCPipeline(conf.Mysql.Name, &conf)
		if err != nil {
			log.Errorf("failed to create pipeline %q: %v", conf.Mysql.Name, err)
			continue
		}
		pm.pipelines = append(pm.pipelines, p)

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.Run(ctx); err != nil {
				log.Errorf("[%s] pipeline terminated with error: %v", p.name, err)
			}
		}()
	}

	log.Infof("%d pipeline(s) started", len(pm.pipelines))
	wg.Wait()
	log.Infof("all pipelines stopped")
	return nil
}
