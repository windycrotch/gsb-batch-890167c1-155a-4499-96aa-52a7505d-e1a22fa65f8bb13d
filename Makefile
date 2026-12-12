build:
	go build -o bin/prensio ./cmd/prensio/main.go

run:
	go run ./cmd/prensio/main.go $(args)

devenv:
	docker compose -f ./docker-compose-devenv.yaml down
	docker compose -f ./docker-compose-devenv.yaml up -d
	docker compose -f ./docker-compose-devenv.yaml ps

rundev:
	go run ./cmd/prensio/main.go run -c sample_configs/prensio_dev_default.toml

# Local, dependency-free acceptance gates. These are exactly the probes used by
# the post-run acceptance harness and need no MySQL, Kafka or credentials.
probe-delivery:
	go test ./pipeline/... -run TestPipelineDelivery -count=1 -v

probe-recovery:
	go test ./pipeline/... -run TestPipelineFailureRecovery -count=1 -v

probe-latency:
	go test ./pipeline/... -run TestPipelineLatencyBudget -count=3 -v

probe: probe-delivery probe-recovery probe-latency

# All engine unit/contract tests plus the canonical probe tests. -p 1 serialises
# package test binaries so the two perf benchmarks do not contend for CPU.
test-local:
	go test -p 1 ./pipeline/engine/... ./pipeline/ -count=1

# Standalone scenario report (normal, recovery, terminal failure, shutdown
# drain/incomplete, transform drop, concurrent pipelines, restart resume).
acceptance:
	go run ./cmd/acceptance

acceptance-perf:
	go run ./cmd/acceptance -perf

# Docker/MySQL/Kafka integration suite. Requires a running Docker daemon and
# the test env from docker-compose-testenv.yaml.
test-integration:
	go test -tags integration ./pipeline/... -count=1 -v

test:
	~/go/bin/ginkgo --fail-fast -vv run pipeline
