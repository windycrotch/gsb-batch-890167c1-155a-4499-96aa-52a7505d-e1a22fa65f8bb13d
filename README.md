![Benthos Captain](docs/images/icon.png "Benthos Captain")

[![Project Status: WIP – Initial development is in progress, but there has not yet been a stable, usable release suitable for the public.](https://www.repostatus.org/badges/latest/wip.svg)](https://www.repostatus.org/#wip)

> ⚠️ **This is a work in progress proof of concept** ⚠️

Benthos Captain is a Kubernetes Operator to orchestrate [Benthos](https://www.benthos.dev/) pipelines.

## Getting Started

Currently, there isn't a stable release of the operator. If you want to install the operator for development purposes, you can follow the [developer guide](./docs/developer-guide.md).

The operator provides a custom resource for managing Benthos pipelines. Once you've got the operator running, you can deploy a `Pipeline` resource to test it out:

```yaml
---
apiVersion: captain.benthos.dev/v1alpha1
kind: Pipeline
metadata:
  name: pipeline-sample
spec:
  replicas: 1
  config:
    input:
      generate:
        mapping: |
          let favorite_animal = env("FAVORITE_ANIMAL") 
          root = match $favorite_animal {
            "cat" => file("/config/cat.txt")
            "dog" => file("/config/dog.txt")
            _ => file("/config/dog.txt")
          }
        interval: 5s
        count: 0

    pipeline:
      processors:
        - mapping: root = content().uppercase()

    output:
      stdout: {}

  configFiles:
    cat.txt: |
      meow
    dog.txt: |
      woof

  env:
    - name: FAVORITE_ANIMAL
      value: cat
```

Once the resource is deployed, you can monitor the state of the resource:

```bash
kubectl get pipelines

NAME                     READY   PHASE     REPLICAS   AVAILABLE   AGE
pipeline-sample   true    Running   2          2           62s
```

## Rolling releases

Changing a `Pipeline`'s configuration performs a controlled rolling update
rather than restarting the workload:

- New pods are only started as a surge; no old replica is removed until its
  replacement is ready. Availability never drops below `replicas - 1` and never
  reaches zero.
- While the rollout is in flight the phase is `Updating` (or `Provisioning` on
  first deploy, `Scaling up`/`Scaling down` for replica-only changes) and the
  `AVAILABLE` column reports the pods that are actually serving.
- Once every new replica is ready the phase converges to `Running` with
  `AVAILABLE == REPLICAS` and the derived Deployment and Content-addressed
  ConfigMaps all match the latest submitted configuration.
- If the new configuration cannot become ready within the rollout deadline
  (20s by default, always under the 30s contract), the phase becomes
  `Deployment failed` and stays there until a different configuration is
  submitted. `AVAILABLE` falls back to the replicas still serving the previous
  good revision. Re-submitting the same failing configuration does not retry it
  or flip the phase back to `Updating`.
- Deleting a `Pipeline` removes its Deployment and every ConfigMap it owns,
  including when the deletion races an in-flight rollout.

The failure deadline can be tuned for local experimentation with
`CAPTAIN_ROLLOUT_TIMEOUT` (a Go duration such as `5s`); it is clamped by the
operator's own default and is only used as an upper bound.

## Verifying locally

The rolling-release behaviour is covered by an envtest-based suite that runs a
real `kube-apiserver` + `etcd` without Docker:

```bash
make envtest-assets   # one-off: download kube-apiserver/etcd/kubectl into ./bin/envtest
make verify           # run hack/verify.sh
```

Or point `KUBEBUILDER_ASSETS` at an existing envtest install and run
`./hack/verify.sh` directly. See `hack/verify.sh` for the exact test list.

