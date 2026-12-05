<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Releases

This page tracks notable changes in Apache Superset Kubernetes Operator releases.

## Unreleased

### Added

- **App log level.** A new `logLevel` field (`debug`, `info`, `warning`, `error` or `critical`) sets the Superset application log level. Set it at the top level for every Python component and lifecycle task, per component on `webServer`, `celeryWorker`, `celeryBeat`, `celeryFlower` and `mcpServer`, or once for all lifecycle tasks with `lifecycle.logLevel`, and it defaults to `info`. Changing it restarts only the components that use the new level and doesn't rerun lifecycle tasks; a new lifecycle level applies the next time a task runs. The websocket server and Gunicorn keep their own settings, `websocketServer.config.logLevel` and `webServer.gunicorn.logLevel`. See [Log Levels](../user-guide/configuration.md#log-levels) ([#487](https://github.com/apache/superset-kubernetes-operator/pull/487), [@EkVid](https://github.com/EkVid)).
- **`DebugLogging` condition.** When a resolved `logLevel` is `debug` and `environment` isn't `Development`, the Superset status gets a `DebugLogging` condition that lists the affected components, and the operator emits one Warning Event. The condition is removed when debug is turned off and doesn't affect `Ready` or `Available`. Only the typed `logLevel` fields are checked, not a `LOG_LEVEL` set in `config`. See [Debug Logging Outside Development](../user-guide/configuration.md#debug-logging-outside-development) ([#487](https://github.com/apache/superset-kubernetes-operator/pull/487), [@EkVid](https://github.com/EkVid)).
- **Lifecycle Events for task completion and pending approval.** The operator now emits a Normal `TaskCompleted` Event on the Superset when a lifecycle task Job succeeds, to pair with the existing `TaskStarted`, `TaskRetry` and `TaskFailed` Events. In `Supervised` upgrade mode, it also emits one `AwaitingApproval` Event with the approve command when an upgrade starts waiting for approval, so the wait shows up in `kubectl describe superset` and in Event-based alerting, not only in the status ([#571](https://github.com/apache/superset-kubernetes-operator/pull/571), [@younsl](https://github.com/younsl)).
- Added `SupersetDatabase` and `SupersetDataset` resources for importing database connections and datasets into a Superset instance. Credentials are referenced from Kubernetes Secrets, generated asset UUIDs are retained in status, and deleting either resource retains its Superset asset([#XYZ](insert link)).

### Changed

- The operator now releases its leader election Lease when it shuts down gracefully, so after a rolling update or node drain a standby or replacement replica takes over within a few seconds instead of waiting about 15 seconds for the Lease to expire. A crashed or killed leader still holds the Lease until it expires. See [High availability](../user-guide/installation.md#high-availability) ([#567](https://github.com/apache/superset-kubernetes-operator/pull/567), [@younsl](https://github.com/younsl)).
- The Helm chart now documents its `nameOverride` and `fullnameOverride` values, and `image.pullPolicy` defaults to unset so the Kubernetes default applies. Rendered pull behavior is unchanged for the default image tag ([#531](https://github.com/apache/superset-kubernetes-operator/pull/531), [@villebro](https://github.com/villebro)).
- The operator's RBAC no longer grants `update` and `patch` on Jobs. Lifecycle task Jobs are only ever created and deleted, so the manager role (Kustomize and Helm) now requests just `get`, `list`, `watch`, `create` and `delete` ([#524](https://github.com/apache/superset-kubernetes-operator/pull/524), [@villebro](https://github.com/villebro)).
- **Celery worker and Beat log at `info` by default.** They used to run at Celery's own default of `warning`, and now run at the resolved `logLevel` (default `info`), so they produce more log output. Set `logLevel: warning` on `celeryWorker` and `celeryBeat`, or at the top level, to keep the previous volume. A custom `command` is unchanged and must pass `--loglevel` itself ([#487](https://github.com/apache/superset-kubernetes-operator/pull/487), [@EkVid](https://github.com/EkVid)).
- Every rendered `superset_config.py` now sets `LOG_LEVEL`, so upgrading the operator rolls every Python component once and reruns the `init` lifecycle task once ([#487](https://github.com/apache/superset-kubernetes-operator/pull/487), [@EkVid](https://github.com/EkVid)).
- **Breaking:** Connection settings are now consolidated under a shared `ConnectionSpec` type. The flat `host`, `port`, `database`, `username` and `password` fields on `metastore`, `valkey` and `lifecycle.seed.source` are now nested under a `connection` block. The old fields map to their new locations as follows:

```text
metastore.host → metastore.connection.host
metastore.hostFrom → metastore.connection.hostFrom
metastore.port → metastore.connection.port
metastore.portFrom → metastore.connection.portFrom
metastore.database → metastore.connection.database
metastore.databaseFrom → metastore.connection.databaseFrom
metastore.username → metastore.connection.username
metastore.usernameFrom → metastore.connection.usernameFrom
metastore.password → metastore.connection.password
metastore.passwordFrom → metastore.connection.passwordFrom

valkey.host → valkey.connection.host
valkey.hostFrom → valkey.connection.hostFrom
valkey.port → valkey.connection.port
valkey.portFrom → valkey.connection.portFrom
valkey.username → valkey.connection.username
valkey.usernameFrom → valkey.connection.usernameFrom
valkey.password → valkey.connection.password
valkey.passwordFrom → valkey.connection.passwordFrom

lifecycle.seed.source.host → lifecycle.seed.source.connection.host (now rejected: use hostFrom)
lifecycle.seed.source.hostFrom → lifecycle.seed.source.connection.hostFrom (now required)
lifecycle.seed.source.port → lifecycle.seed.source.connection.port
lifecycle.seed.source.portFrom → lifecycle.seed.source.connection.portFrom
lifecycle.seed.source.database → lifecycle.seed.source.connection.database
lifecycle.seed.source.databaseFrom → lifecycle.seed.source.connection.databaseFrom
lifecycle.seed.source.username → lifecycle.seed.source.connection.username
lifecycle.seed.source.usernameFrom → lifecycle.seed.source.connection.usernameFrom
lifecycle.seed.source.password → lifecycle.seed.source.connection.password
lifecycle.seed.source.passwordFrom → lifecycle.seed.source.connection.passwordFrom

Unchanged: metastore.uri, metastore.uriFrom, metastore.type, metastore.driver,
metastore.createDatabase, and the valkey ssl, cache, celery and results sub-specs.
New and ignorable: valkey.connection.database and valkey.connection.databaseFrom.
Inline password fields stay Development-only at their new nested paths.
```

Migrate your configuration as follows:

```yaml
# Before (0.4.0 and earlier)
spec:
  metastore:
    type: PostgreSQL
    host: db.example.com
    port: 5432
    database: superset
    username: superset
    passwordFrom:
      name: db-credentials
      key: password
  valkey:
    host: valkey.default.svc
    passwordFrom:
      name: valkey-credentials
      key: password
  lifecycle:
    seed:
      source:
        host: postgres-prod.db.svc
        database: superset_prod
        username: prod_reader
        passwordFrom:
          name: prod-reader-creds
          key: password
```

The updated configuration is as follows:

```yaml
spec:
  metastore:
    type: PostgreSQL
    connection:
      host: db.example.com
      port: 5432
      database: superset
      username: superset
      passwordFrom:
        name: db-credentials
        key: password
  valkey:
    connection:
      host: valkey.default.svc
      passwordFrom:
        name: valkey-credentials
        key: password
  lifecycle:
    seed:
      source:
        connection:
          # inline host is no longer accepted; hostFrom is required
          hostFrom:
            name: prod-reader-connection
            key: host
          database: superset_prod
          username: prod_reader
          passwordFrom:
            name: prod-reader-creds
            key: password
```

Move these fields under the new `connection` blocks in your Superset resources before upgrading: once the new CRD is applied, the API server drops the old flat fields and `kubectl apply` with strict field validation rejects them, see [Upgrading the operator](../user-guide/installatSion.md#upgrading-the-operator) for more information ([#XYZ](https://github.com/apache/superset-kubernetes-operator/pull/XYZ), [@JosephSun2003](https://github.com/JosephSun2003)).

### Fixed

- At the default log level, the operator no longer repeats drain progress, "upgrade awaiting approval", env var override warnings, or foreign-owner cleanup skips on every reconcile. These messages are logged once when the state changes, or at debug level ([#528](https://github.com/apache/superset-kubernetes-operator/pull/528), [@villebro](https://github.com/villebro)).
- Setting `webServer.gunicorn.workerClass` to a class other than `gthread` (for example `sync` or `gevent`) without setting `threads` no longer runs the web server as gthread. The preset's thread count used to apply anyway, and Gunicorn switches to gthread whenever threads is greater than 1. Such web servers now use 1 thread and roll once on upgrade; set `threads` explicitly to keep the old behavior ([#522](https://github.com/apache/superset-kubernetes-operator/pull/522), [@villebro](https://github.com/villebro)).
- Port fields (`metastore.port`, `valkey.port`, `lifecycle.seed.source.port`, and each component's `service.port`) now reject values outside 1–65535 when the resource is applied, instead of failing later during reconciliation or at runtime. `service.port: 0` used to mean "use the default port" and is no longer accepted; omit the field instead ([#521](https://github.com/apache/superset-kubernetes-operator/pull/521), [@villebro](https://github.com/villebro)).
- The `celeryWorker.celery.maxMemoryPerChild` description now gives the unit as KiB, which is what Celery's `--max-memory-per-child` expects. It used to say bytes, so a value set from that description is 1024 times larger than intended and effectively disables the limit ([#521](https://github.com/apache/superset-kubernetes-operator/pull/521), [@villebro](https://github.com/villebro)).
- Outside Development, the operator now ignores inline `websocketServer.config`, `lifecycle.init.adminUser` and `lifecycle.init.loadExamples` even if a resource gets past CRD validation (for example on clusters older than Kubernetes 1.25, which ignore CRD validation rules), as it already did for the other inline secrets ([#525](https://github.com/apache/superset-kubernetes-operator/pull/525), [@villebro](https://github.com/villebro)).
- Messages about a lifecycle task Pod that cannot start (for example `CreateContainerConfigError` or an unschedulable Pod) are now truncated to 256 bytes before they reach the Superset status and Events, as Job failure messages already were. Truncation no longer splits multi-byte UTF-8 characters ([#526](https://github.com/apache/superset-kubernetes-operator/pull/526), [@villebro](https://github.com/villebro)).
- Component and lifecycle task ConfigMaps, the websocket config ConfigMap, and the maintenance-page Deployment and ConfigMap now carry the `superset.apache.org/parent` label like the other resources the operator creates, so `kubectl get -l superset.apache.org/parent=<name>` lists them too ([#527](https://github.com/apache/superset-kubernetes-operator/pull/527), [@villebro](https://github.com/villebro)).

### Removed

- **Breaking:** `lifecycle.seed.source.type` is removed. The seed source now always uses `metastore.type`, which selects the dump and restore tools, the default source port and the default seed image. A source type that differed from the metastore could only fail at runtime, because the default seed command restores with the source database's tools. Remove `source.type` from your Superset resources before upgrading; resources where it matched the metastore keep their seed checksum and don't re-seed. For a cross-engine seed, set `lifecycle.seed.command`, `image` and `source.connection.port` explicitly ([#523](https://github.com/apache/superset-kubernetes-operator/pull/523), [@villebro](https://github.com/villebro)).

## 0.4.0 - 2026-11-22

### Added

- **Helm `dnsPolicy` and `dnsConfig`.** The Helm chart now exposes `dnsPolicy` and `dnsConfig` values for the operator manager pod ([#394](https://github.com/apache/superset-kubernetes-operator/pull/394), [@younsl](https://github.com/younsl)).
- **Helm `priorityClassName`.** The Helm chart now exposes a [`priorityClassName`](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/) value that sets the PriorityClass of the operator manager pods. Unset by default, which keeps the cluster default priority ([#420](https://github.com/apache/superset-kubernetes-operator/pull/420), [@younsl](https://github.com/younsl)).
- **Removing default probes.** Setting `livenessProbe`, `readinessProbe`, or `startupProbe` to `{}` now removes the operator's default probe. It works on every component and follows the usual top-level and per-component override rules ([#427](https://github.com/apache/superset-kubernetes-operator/pull/427), [@younsl](https://github.com/younsl)).
- **Helm `extraEnv`.** The Helm chart now exposes an `extraEnv` value that appends environment variables to the operator manager container, for example a `GOMEMLIMIT` derived from the memory limit. `WATCH_NAMESPACE` is rejected because the `watch` block owns it ([#426](https://github.com/apache/superset-kubernetes-operator/pull/426), [@younsl](https://github.com/younsl)).
- **`sup` short name.** The `Superset` resource now has the short name `sup`, so `kubectl get sup` works the same as `kubectl get superset` ([#480](https://github.com/apache/superset-kubernetes-operator/pull/480), [@younsl](https://github.com/younsl)).
- **External scaling.** A new `scalingMode` field hands a component's replica count to an external controller, such as a [KEDA](https://keda.sh) `ScaledObject` that scales Celery workers on broker queue depth. With `scalingMode: External`, the operator keeps the Deployment's live replica count and creates no HPA for the component. Set it at the top level for every scalable component or per component; a component's `scalingMode: Operator` opts it out of a top-level `External`. `replicas` and `autoscaling` are rejected where the effective mode is `External`. See [External scaling](../user-guide/configuration.md#external-scaling) ([#506](https://github.com/apache/superset-kubernetes-operator/pull/506), [@lucargir](https://github.com/lucargir)).

### Changed

- Optional string values in the Helm chart (`image.tag`, `serviceAccount.name`, `logLevel`, `metrics.certSecretName`, `metrics.serviceMonitor.scrapeTimeout`, `dnsPolicy`, `podDisruptionBudget.unhealthyPodEvictionPolicy`) now default to `~` (null) instead of `""`, matching the chart's other unset values. Rendered output is unchanged, and explicit empty strings are still accepted ([#394](https://github.com/apache/superset-kubernetes-operator/pull/394), [@younsl](https://github.com/younsl)).
- **Breaking:** `podTemplate.container.ports` is removed. Each component now always listens on its operator default port, and its Service `targetPort`, default probes, and NetworkPolicy always target that port. Overriding the first port used to move the Service, probes, and NetworkPolicy without changing the port the server listened on, so the pods restarted in a loop. A port set on the top-level `podTemplate.container` was also merged into every HTTP component. Remove `ports` from your Superset resources before upgrading: once the new CRD is applied (see [Upgrading the operator](../user-guide/installation.md#upgrading-the-operator)), the API server drops the field from stored resources, and `kubectl apply` with strict field validation rejects it. Instances that set `ports` go back to the default port and roll once on upgrade. To change the port clients connect to, use `service.port` ([#462](https://github.com/apache/superset-kubernetes-operator/pull/462), [@younsl](https://github.com/younsl)).
- **Celery worker liveness probe.** The Celery worker now gets a default liveness probe that runs `celery inspect ping` against the pod's own worker node, so a worker that stays Running but no longer answers over the broker is restarted. Timings match the upstream Superset Helm chart (120s initial delay, 60s period and timeout, 3 failures). Existing worker Deployments roll once on upgrade, and setting `livenessProbe` on the worker replaces the default ([#427](https://github.com/apache/superset-kubernetes-operator/pull/427), [@younsl](https://github.com/younsl)).
- `webServer.gunicorn.workerClass`, `webServer.gunicorn.logLevel`, `celeryWorker.celery.pool`, `celeryWorker.celery.optimization`, and `valkey.ssl.certRequired` no longer have a fixed list of allowed values. The operator passes them to Gunicorn, Celery, and the Valkey client unchanged, so values added in newer releases of those projects work without an operator update ([#508](https://github.com/apache/superset-kubernetes-operator/pull/508), [@villebro](https://github.com/villebro)).
- The operator's Pod cache now holds only pods that carry the `superset.apache.org/parent` label instead of every Pod it can see. In a cluster-scoped install this greatly reduces manager memory use on busy clusters: with 2,000 unrelated pods, steady memory dropped from about 47 MiB to 17 MiB ([#441](https://github.com/apache/superset-kubernetes-operator/pull/441), [@younsl](https://github.com/younsl)).

### Fixed

- **User-managed HPAs and PDBs are no longer deleted.** The operator used to delete an unowned HPA or PDB named after a component Deployment, such as one created with `kubectl autoscale`, whenever that component had no `autoscaling` or `podDisruptionBudget` and again on every lifecycle drain. Component cleanup now finds resources by the operator's labels, and by name only for resources the Superset owns ([#507](https://github.com/apache/superset-kubernetes-operator/pull/507), [@villebro](https://github.com/villebro)).
- An Ingress with neither `host` nor `hosts` set (for example only `className: alb`) is now created with a single rule that matches every hostname. Previously the API server rejected the Ingress because it had no rules, so reconciliation failed and no Ingress was created ([#461](https://github.com/apache/superset-kubernetes-operator/pull/461), [@younsl](https://github.com/younsl)).

## 0.3.1 - 2026-10-21

### Fixed

- Credential redaction in lifecycle task failure messages now masks the whole value when a quoted credential key is followed by empty quotes and more characters, such as `{"password": ""hunter2}`. Previously the characters after the empty quotes were left in the parent Superset status and Kubernetes Events ([#437](https://github.com/apache/superset-kubernetes-operator/pull/437), [@younsl](https://github.com/younsl)).
- Setting `spec.valkey.ssl` without certificate files (for example `ssl: {}` for managed Valkey or Redis with in-transit encryption) no longer crash-loops the Celery worker. The operator now renders `ssl_cert_reqs` and the Celery `broker_use_ssl` and `redis_backend_use_ssl` options whenever SSL is enabled, and `ssl.certRequired` takes effect without certificate paths. Deployments that use SSL roll once on upgrade ([#440](https://github.com/apache/superset-kubernetes-operator/pull/440), [@younsl](https://github.com/younsl)).
- Built with Go 1.27.2 and `golang.org/x/net` v0.60.0, which pick up upstream security fixes.

## 0.3.0 - 2026-09-30

### Added

- Structured metastore, Valkey, and lifecycle seed-source connection fields can now be sourced individually from Kubernetes Secret keys, allowing `Superset` resources to consume provisioner-owned endpoints and credentials without copying discovered values or assembling a separate connection URI ([#369](https://github.com/apache/superset-kubernetes-operator/pull/369)).
- **Helm `podDisruptionBudget`.** The Helm chart now exposes a `podDisruptionBudget` value that renders a [PodDisruptionBudget](https://kubernetes.io/docs/concepts/workloads/pods/disruptions/#pod-disruption-budgets) for the operator manager pods. It is disabled by default and falls back to `maxUnavailable: 1` when no bound is set. Rendering fails for integer or percentage bounds that would leave zero allowed disruptions at the configured `replicas` (for example `minAvailable: 1` with one replica, or `maxUnavailable: 0`), so the budget never blocks node drains. See [High availability](../user-guide/installation.md#high-availability) for the recommended multi-replica setup. [`unhealthyPodEvictionPolicy`](https://kubernetes.io/docs/tasks/run-application/configure-pdb/#unhealthy-pod-eviction-policy) can be set to `AlwaysAllow` so drains can evict a crash-looping manager ([#386](https://github.com/apache/superset-kubernetes-operator/pull/386), [@younsl](https://github.com/younsl)).

### Changed

- **Helm chart requires leader election for multiple replicas.** Rendering now fails when `replicas` is greater than 1 and `leaderElection.enabled` is `false`. Replicas are active/standby behind the [leader election Lease](https://kubernetes.io/docs/concepts/architecture/leases/#leader-election); without it every replica reconciles the same `Superset` resources and races on Jobs, drains, and status. Existing releases with that combination fail `helm upgrade` until leader election is enabled or the release is scaled to one replica ([#390](https://github.com/apache/superset-kubernetes-operator/pull/390), [@younsl](https://github.com/younsl)).
- Valkey's default port is now applied at runtime, aligning it with the existing structured-metastore behavior, instead of being stored by CRD defaulting. Resources that omit both `valkey.port` and `valkey.portFrom` therefore no longer materialize `port: 6379`, while generated configuration continues to use port 6379. This permits `portFrom` without a defaulted literal conflicting at admission ([#369](https://github.com/apache/superset-kubernetes-operator/pull/369)).
- Kubernetes support now covers the three newest `kind`-published minor versions instead of two. CI tests Kubernetes 1.37, 1.36, and 1.35 natively, with the experimental `next` lane disabled again ([#315](https://github.com/apache/superset-kubernetes-operator/pull/315)).

### Fixed

- The default MySQL tool image for the seed task and the `createDatabase` init container is now `mysql:8.4`. The previous default, `mysql:8-alpine`, does not exist on Docker Hub, so MySQL seeding and database auto-creation failed with an image pull error unless an image was set explicitly. Staging instances that seed from MySQL with the default image re-seed once after upgrading, because the seed image is part of the seed task checksum ([#389](https://github.com/apache/superset-kubernetes-operator/pull/389), [@younsl](https://github.com/younsl)).
- The operator-managed maintenance page now sets `seccompProfile: RuntimeDefault` on its container, so it is admitted in namespaces enforcing the restricted Pod Security Standard (its other hardened defaults were already set, but the missing seccomp profile caused rejection) ([#362](https://github.com/apache/superset-kubernetes-operator/pull/362), [@villebro](https://github.com/villebro)).
- The operator no longer crash-loops on clusters where Gateway API is installed but serves only `v1beta1`: optional-API detection now pins the version the operator actually uses (`HTTPRoute` v1, `ServiceMonitor` v1) instead of matching any version of the Kind ([#361](https://github.com/apache/superset-kubernetes-operator/pull/361), [@villebro](https://github.com/villebro)).
- Component Services of type `NodePort` or `LoadBalancer` that do not pin `service.nodePort` no longer churn: the operator now preserves the apiserver-allocated node port across reconciles instead of triggering a re-allocation each time, which previously changed the external port and broke external access ([#360](https://github.com/apache/superset-kubernetes-operator/pull/360), [@villebro](https://github.com/villebro)).
- The operator now requests `update` on `supersets/finalizers`, so reconciliation no longer fails on clusters with the `OwnerReferencesPermissionEnforcement` admission plugin enabled (e.g. OpenShift), where the API server previously rejected the `blockOwnerDeletion` owner references the operator sets on child resources ([#359](https://github.com/apache/superset-kubernetes-operator/pull/359), [@villebro](https://github.com/villebro)).
- The chart no longer rejects top-level values it does not declare, so shared values files and deploy tooling that injects release metadata no longer fail schema validation. Nested value blocks are still strictly validated ([#366](https://github.com/apache/superset-kubernetes-operator/pull/366), [@ThomasJLLN](https://github.com/ThomasJLLN)).

### Security

- Every operator-created container (component Deployments, lifecycle task Jobs, and the create-database init container) now defaults to a hardened securityContext — `allowPrivilegeEscalation: false`, all capabilities dropped, and `seccompProfile: RuntimeDefault` — filled per-field only where you have not set them yourself. This hardens workloads on permissive clusters and satisfies several of the restricted Pod Security Standard's requirements out of the box; full restricted compatibility still requires user-provided non-root settings (`runAsNonRoot`/`runAsUser` are not defaulted, because the Superset image declares a named user and a numeric UID cannot be safely defaulted across vanilla and OpenShift clusters). This changes pod templates, so workloads roll once on upgrade ([#363](https://github.com/apache/superset-kubernetes-operator/pull/363), [@villebro](https://github.com/villebro)).
- **Breaking:** CRs with `serviceAccount.create=true` (or unset) and `serviceAccount.name != metadata.name` are now rejected at admission. To use a pre-existing ServiceAccount with a different name, set `serviceAccount.create=false` ([#324](https://github.com/apache/superset-kubernetes-operator/pull/324), [@villebro](https://github.com/villebro)).
- Instances that had pinned the `superset.apache.org/config-checksum` pod annotation roll once on upgrade as the operator's computed checksum reasserts itself, closing a gap where a pinned annotation could freeze out config and `SECRET_KEY` rotations while status misreported as reconciled ([#331](https://github.com/apache/superset-kubernetes-operator/pull/331), [@villebro](https://github.com/villebro)).
- **Breaking:** Valkey cache and results-backend `keyPrefix` values are now constrained to `^[A-Za-z0-9._:-]*$` (max 128 characters); values containing spaces, slashes, or other characters outside that set are rejected. The safer rendering also causes a one-time config-checksum change and pod roll on upgrade ([#325](https://github.com/apache/superset-kubernetes-operator/pull/325), [@villebro](https://github.com/villebro)).
- Seed `excludeTables`, `excludeTableData`, and `postSeedSQL` values are now passed literally to generated seed scripts; values that previously relied on shell expansion no longer expand ([#325](https://github.com/apache/superset-kubernetes-operator/pull/325), [@villebro](https://github.com/villebro)).
- **Breaking:** Celery Flower is no longer published on the Ingress/Gateway surface in `Production` by default. Flower's default command ships without authentication and its dashboard discloses task names and arguments — for Superset, other users' async SQL Lab statements and alert/report payloads. In `Production` (the default) Flower is fanned out onto the end-user host — and its port opened in the built-in NetworkPolicy — only when you explicitly set `celeryFlower.service.gatewayPath`; `Development` and `Staging` continue to publish it by default. To keep exposing Flower in Production, set `celeryFlower.service.gatewayPath` (e.g. `/flower`) after placing authentication in front of it (e.g. `FLOWER_BASIC_AUTH` injected from a Secret via `celeryFlower.podTemplate.container.env`) ([#279](https://github.com/apache/superset-kubernetes-operator/pull/279), [@villebro](https://github.com/villebro)).
- **Breaking:** A `Production` Superset CR can no longer be changed in place to `Development` or `Staging`; delete and recreate the instance to change environment out of `Production`. Upgrades toward `Production` and non-Production transitions are unaffected ([#327](https://github.com/apache/superset-kubernetes-operator/pull/327), [@villebro](https://github.com/villebro)).

## 0.2.0 - 2026-08-11

### Added

- **Seconds and year precision in `cronSchedule`.** Lifecycle task `cronSchedule` fields now accept 6- and 7-field cron expressions in addition to the classic 5-field form — an optional leading seconds field and/or trailing year field (e.g. `*/30 * * * * *` every 30 seconds, `0 0 2 * * * 2027`). Existing 5-field schedules are unaffected ([#238](https://github.com/apache/superset-kubernetes-operator/pull/238), [@villebro](https://github.com/villebro)).
- **Helm `imagePullSecrets`.** The Helm chart now exposes an `imagePullSecrets` value that sets `spec.template.spec.imagePullSecrets` on the operator Deployment, letting operators pull the manager image from a private registry. The referenced Secrets must already exist in the release namespace — the chart does not create them ([#240](https://github.com/apache/superset-kubernetes-operator/pull/240), [@younsl](https://github.com/younsl)).
- **Helm `topologySpreadConstraints`.** The Helm chart now exposes a `topologySpreadConstraints` value that sets `spec.template.spec.topologySpreadConstraints` on the operator Deployment, letting operators distribute manager pods across failure domains such as nodes and zones ([#213](https://github.com/apache/superset-kubernetes-operator/pull/213), [@younsl](https://github.com/younsl)).
- **Helm `revisionHistoryLimit`.** The Helm chart now exposes a `revisionHistoryLimit` value that allows setting `spec.revisionHistoryLimit` on the operator Deployment, capping the number of old ReplicaSets retained for rollback ([@younsl](https://github.com/younsl)).
- **Helm extra manifests.** The Helm chart now supports `extraManifests` for rendering trusted, release-scoped Kubernetes manifests with Helm `tpl`. Use it for companion resources owned by the operator release, not shared cluster infrastructure such as Gateway API controllers, CRDs, or shared Gateways ([#196](https://github.com/apache/superset-kubernetes-operator/pull/196), [@younsl](https://github.com/younsl)).
- **Helm resize policy.** The Helm chart now supports `resizePolicy` on the manager container, controlling whether an in-place pod resize (InPlacePodVerticalScaling) restarts the container ([#200](https://github.com/apache/superset-kubernetes-operator/pull/200), [@younsl](https://github.com/younsl)).

### Changed

- **Breaking:** renamed the "version" status fields to "tag". `status.version` → `status.tag` (the `kubectl get` column is renamed **Version** → **Tag**), and `status.lifecycle.upgrade.fromVersion`/`toVersion` → `fromTag`/`toTag`. No behavior change.
- **Breaking:** downgrade blocking is removed. Any change to the lifecycle image tag now re-runs the migrate task (`superset db upgrade`) regardless of direction — the operator no longer performs semver comparison or sets `status.phase: Blocked` on a version decrease. The migrate task only runs `superset db upgrade` (Superset's down migrations are poorly tested and often break, so the operator never runs them), so take a database backup before an upgrade if you may need to revert. The `direction` field is removed from `status.lifecycle.upgrade`, and the `VersionComparisonSkipped` warning event no longer fires.
- **Breaking:** the lifecycle `clone` task is renamed to `seed`. Rename `spec.lifecycle.clone` to `spec.lifecycle.seed` (and its `postCloneSQL` field to `postSeedSQL`) in your Superset resources. The task Job name suffix changes from `-clone` to `-seed`, and the lifecycle status phase from `Cloning` to `Seeding`. Custom `seed.command` scripts must read the renamed `SUPERSET_OPERATOR__SEED_SRC_*` environment variables.

### Security

- **Credential redaction in task failure output.** Lifecycle task failure messages are now scrubbed with best-effort pattern-based redaction before being persisted to the parent Superset status and Kubernetes Events: passwords embedded in connection URIs and common credential assignments (`password=...`, `token=...`, etc.) are masked. This mitigates the known limitation where a failing task command could leak credential fragments into status ([@younsl](https://github.com/younsl)).

## 0.1.1 - 2026-06-29

### Fixed

- Honor HPA-managed replica counts: the operator no longer overwrites the replica count on Deployments whose scaling is owned by a HorizontalPodAutoscaler ([#152](https://github.com/apache/superset-kubernetes-operator/pull/152), [@pashtet04](https://github.com/pashtet04)).

## 0.1.0 - 2026-06-10

### Added

- Initial release ([@villebro](https://github.com/villebro)).

### Known limitations

- **Websocket server is experimental.** The websocket server is not yet well supported and is pending security hardening; it is not recommended for production use.
- **Downgrade protection requires semver image tags.** Downgrades are detected and blocked only when both image tags are valid semver. Non-semver tags (`latest`, date stamps, digest pins) cannot be ordered, so the operator emits a `VersionComparisonSkipped` warning and proceeds without blocking. See [Lifecycle](../user-guide/lifecycle.md).
- **Task failure messages may include credential fragments.** Lifecycle task failure output is truncated into `status` and could contain fragments of task stdout, including credentials. See [security.md](security.md).
