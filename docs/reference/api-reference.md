# API Reference

## Packages
- [superset.apache.org/v1alpha1](#supersetapacheorgv1alpha1)


## superset.apache.org/v1alpha1

Package v1alpha1 contains API Schema definitions for the superset v1alpha1 API group.

### Resource Types
- [Superset](#superset)
- [SupersetDatabase](#supersetdatabase)
- [SupersetDataset](#supersetdataset)



#### AdminUserSpec



AdminUserSpec defines admin user credentials for dev-mode initialization.



_Appears in:_
- [InitTaskSpec](#inittaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `username` _string_ | Admin username. | admin | Optional: \{\} <br /> |
| `password` _string_ | Admin password. Stored as plain-text env var in Development mode. | admin | Optional: \{\} <br /> |
| `firstName` _string_ | Admin first name. | Superset | Optional: \{\} <br /> |
| `lastName` _string_ | Admin last name. | Admin | Optional: \{\} <br /> |
| `email` _string_ | Admin email. | admin@example.com | Optional: \{\} <br /> |


#### AutoscalingSpec



AutoscalingSpec configures a HorizontalPodAutoscaler.



_Appears in:_
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [ScalableComponentSpec](#scalablecomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `minReplicas` _integer_ | Minimum replica count (defaults to 1). |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `maxReplicas` _integer_ | Maximum replica count; HPA will not scale above this. |  | Maximum: 100 <br />Minimum: 1 <br /> |
| `metrics` _[MetricSpec](https://pkg.go.dev/k8s.io/api/autoscaling/v2#MetricSpec) array_ | Metrics for the HPA. Supports CPU, memory, custom, and external metrics. When empty, Kubernetes defaults to 80% average CPU utilization. |  | Optional: \{\} <br /> |


#### BaseTaskSpec



BaseTaskSpec contains fields shared by all lifecycle task types.



_Appears in:_
- [InitTaskSpec](#inittaskspec)
- [MigrateTaskSpec](#migratetaskspec)
- [RotateTaskSpec](#rotatetaskspec)
- [SchedulableBaseTaskSpec](#schedulablebasetaskspec)
- [SeedTaskSpec](#seedtaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |


#### CeleryBeatComponentSpec



CeleryBeatComponentSpec defines the celery beat component on the parent CRD.
CeleryBeat is a singleton: it always runs with one replica, and the
inherited `spec.replicas` value (if any) is ignored. The spec exposes no
replicas field, no autoscaling, and no PodDisruptionBudget by design.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment-level overrides (strategy, revision history). Replica count is fixed at 1 by the controller and cannot be overridden. |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod and container template for Celery beat pods. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-component raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for this component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level for this component. Overrides spec.logLevel; defaults to info when neither is set. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely). |  | Optional: \{\} <br /> |


#### CeleryFlowerComponentSpec



CeleryFlowerComponentSpec defines the celery flower component on the parent CRD.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-component raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for this component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level for this component. Overrides spec.logLevel; defaults to info when neither is set. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `service` _[ComponentServiceSpec](#componentservicespec)_ | Service configuration (type, port, annotations). |  | Optional: \{\} <br /> |


#### CeleryWorkerComponentSpec



CeleryWorkerComponentSpec defines the celery worker component on the parent CRD.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-component raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for this component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level for this component. Overrides spec.logLevel; defaults to info when neither is set. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `celery` _[CeleryWorkerProcessSpec](#celeryworkerprocessspec)_ | Celery worker execution configuration. Controls concurrency, pool type, and related parameters. |  | Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely). |  | Optional: \{\} <br /> |


#### CeleryWorkerProcessSpec



CeleryWorkerProcessSpec configures Celery worker execution parameters.
Fields controlled by presets: concurrency.
All other fields have static defaults independent of preset.



_Appears in:_
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `preset` _[Preset](#preset)_ | Preset controlling the concurrency default. Individual fields override preset-computed values. |  | Enum: [disabled conservative balanced performance aggressive] <br />Optional: \{\} <br /> |
| `concurrency` _integer_ | Number of concurrent task workers (maps to celery -c flag). |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `pool` _string_ | Celery pool implementation (e.g. prefork, threads, gevent), passed to celery worker --pool as-is. Defaults to prefork. |  | Optional: \{\} <br /> |
| `optimization` _string_ | Task distribution optimization strategy (e.g. fair, default), passed to celery worker -O as-is. Defaults to fair. |  | Optional: \{\} <br /> |
| `maxTasksPerChild` _integer_ | Maximum tasks a worker process handles before being replaced (prefork only; 0 = unlimited). |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `maxMemoryPerChild` _integer_ | Maximum resident memory in KiB per worker before being replaced (prefork only; 0 = disabled). Passed to celery worker --max-memory-per-child, which is measured in kilobytes. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `prefetchMultiplier` _integer_ | Task prefetch multiplier — number of tasks prefetched per worker. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `softTimeLimit` _integer_ | Soft time limit in seconds — raises SoftTimeLimitExceeded (0 = disabled). |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `timeLimit` _integer_ | Hard time limit in seconds — kills the task (0 = disabled). |  | Minimum: 0 <br />Optional: \{\} <br /> |


#### ComponentPhase

_Underlying type:_ _string_

ComponentPhase summarizes the workload state of a component.

_Validation:_
- Enum: [Pending Progressing Ready Unavailable Drained]

_Appears in:_
- [ComponentRefStatus](#componentrefstatus)

| Field | Description |
| --- | --- |
| `Pending` | ComponentPhasePending means the component Deployment does not exist yet. |
| `Progressing` | ComponentPhaseProgressing means the component Deployment is rolling out. |
| `Ready` | ComponentPhaseReady means all desired replicas are ready. |
| `Unavailable` | ComponentPhaseUnavailable means the component has no ready replicas. |
| `Drained` | ComponentPhaseDrained means the component is scaled down while lifecycle tasks run. |


#### ComponentRefStatus



ComponentRefStatus holds the status summary of a managed component.



_Appears in:_
- [ComponentStatusMap](#componentstatusmap)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `phase` _[ComponentPhase](#componentphase)_ | Phase summarizes the component workload state. |  | Enum: [Pending Progressing Ready Unavailable Drained] <br />Optional: \{\} <br /> |
| `resources` _[ComponentResourceStatus](#componentresourcestatus) array_ | Resources lists the Kubernetes resources currently expected for this component and whether the operator can observe them. |  | Optional: \{\} <br /> |
| `image` _string_ | Image currently configured on the component's main container. |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count used for status reporting. |  | Optional: \{\} <br /> |
| `readyReplicas` _integer_ | ReadyReplicas is the number of ready component pods. |  | Optional: \{\} <br /> |
| `updatedReplicas` _integer_ | UpdatedReplicas is the number of pods updated to the current template. |  | Optional: \{\} <br /> |
| `availableReplicas` _integer_ | AvailableReplicas is the number of available component pods. |  | Optional: \{\} <br /> |
| `configChecksum` _string_ | Checksum stamped on the component pod template by the parent. Drives rolling restarts; surfaced here so users can see which revision each component is reconciling against. |  | Optional: \{\} <br /> |
| `message` _string_ | Message gives a short human-oriented reason when the component is not ready. |  | Optional: \{\} <br /> |


#### ComponentResourceState

_Underlying type:_ _string_

ComponentResourceState reports whether an expected component resource exists.

_Validation:_
- Enum: [Present Missing]

_Appears in:_
- [ComponentResourceStatus](#componentresourcestatus)

| Field | Description |
| --- | --- |
| `Present` | ComponentResourcePresent means the resource exists. |
| `Missing` | ComponentResourceMissing means the resource does not exist. |


#### ComponentResourceStatus



ComponentResourceStatus describes one Kubernetes resource managed for a
component.



_Appears in:_
- [ComponentRefStatus](#componentrefstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `kind` _string_ | Resource kind, for example Deployment, Service, ConfigMap, HorizontalPodAutoscaler. |  |  |
| `name` _string_ | Resource name. |  |  |
| `status` _[ComponentResourceState](#componentresourcestate)_ | Observed status: Present or Missing. |  | Enum: [Present Missing] <br /> |


#### ComponentServiceSpec



ComponentServiceSpec defines the Service configuration for a component.



_Appears in:_
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `type` _[ServiceType](https://pkg.go.dev/k8s.io/api/core/v1#ServiceType)_ | Service type (ClusterIP, NodePort, LoadBalancer). | ClusterIP | Enum: [ClusterIP NodePort LoadBalancer] <br />Optional: \{\} <br /> |
| `port` _integer_ | Service port exposed to clients. Defaults to the component's standard port (8088 for web server, 5555 for Flower). |  | Maximum: 65535 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `nodePort` _integer_ | Fixed NodePort number when type=NodePort (30000-32767). If omitted, Kubernetes auto-assigns. |  | Maximum: 32767 <br />Minimum: 30000 <br />Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | Service annotations (e.g., for cloud load balancer configuration). |  | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | Service labels; merged with operator-managed labels. |  | Optional: \{\} <br /> |
| `gatewayPath` _string_ | URL path prefix for this component's HTTPRoute/Ingress rule. Used when spec.networking.gateway or spec.networking.ingress is set. Default paths when the component is published: /ws (websocket), /mcp (MCP server), /flower (Celery Flower). For Celery Flower this field also gates external publication in Production: because Flower ships without authentication, it is fanned out onto the Ingress/Gateway surface only when this field is set (Development and Staging publish it by default). |  | Pattern: `^/[a-zA-Z0-9/_.-]+$` <br />Optional: \{\} <br /> |


#### ComponentSpec



ComponentSpec defines per-component identity fields.
Embedded by all deployment component specs (not by LifecycleSpec).



_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |


#### ComponentStatusMap



ComponentStatusMap holds status for each component.



_Appears in:_
- [SupersetStatus](#supersetstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `webServer` _[ComponentRefStatus](#componentrefstatus)_ | Web server status. |  | Optional: \{\} <br /> |
| `celeryWorker` _[ComponentRefStatus](#componentrefstatus)_ | Celery worker status. |  | Optional: \{\} <br /> |
| `celeryBeat` _[ComponentRefStatus](#componentrefstatus)_ | Celery beat status. |  | Optional: \{\} <br /> |
| `celeryFlower` _[ComponentRefStatus](#componentrefstatus)_ | Celery Flower status. |  | Optional: \{\} <br /> |
| `websocketServer` _[ComponentRefStatus](#componentrefstatus)_ | Websocket server status. |  | Optional: \{\} <br /> |
| `mcpServer` _[ComponentRefStatus](#componentrefstatus)_ | MCP server status. |  | Optional: \{\} <br /> |


#### ConnectionSpec



ConnectionSpec is an extract of the following fields from Metastore: Host,
Port, Username, Password and corresponding secret refs.



_Appears in:_
- [MetastoreSpec](#metastorespec)
- [SeedSourceSpec](#seedsourcespec)
- [SupersetDatabaseSpec](#supersetdatabasespec)
- [ValkeySpec](#valkeyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `host` _string_ | The database hostname. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `hostFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database hostname. Mutually exclusive with Host. |  | Optional: \{\} <br /> |
| `port` _integer_ | Database port, defaults per type (metastore.type in the case of SeedSourceSpec) (5432 for PostgreSQL, 3306 for MySQL) when Port and PortFrom are unset. |  | Optional: \{\} <br /> |
| `portFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database port as a decimal string. Mutually exclusive with Port. |  | Optional: \{\} <br /> |
| `database` _string_ | The database name to connect to. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `databaseFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database name. Mutually exclusive with Database. |  | Optional: \{\} <br /> |
| `username` _string_ | The database username. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `usernameFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database username. Mutually exclusive with Username. |  | Optional: \{\} <br /> |
| `password` _string_ | The database password. In Staging or Production, CRD validation rejects plain text passwords — use passwordFrom to reference a Kubernetes Secret. |  | Optional: \{\} <br /> |
| `passwordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database password. Mutually exclusive with Password. |  | Optional: \{\} <br /> |


#### ContainerImageSpec



ContainerImageSpec defines a generic container image. Unlike ImageSpec, it
has no Superset-specific repository default — the operator selects a
context-appropriate default at reconcile time when fields are omitted (e.g.,
`nginx:alpine` for the maintenance page, `postgres:17-alpine` /
`mysql:8.4` for the seed Job). Use this type for non-Superset images.



_Appears in:_
- [MaintenancePageSpec](#maintenancepagespec)
- [SeedTaskSpec](#seedtaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `repository` _string_ | Container image repository. |  | Optional: \{\} <br /> |
| `tag` _string_ | Image tag. |  | Optional: \{\} <br /> |
| `pullPolicy` _[PullPolicy](https://pkg.go.dev/k8s.io/api/core/v1#PullPolicy)_ | Image pull policy (IfNotPresent, Always, Never). | IfNotPresent | Optional: \{\} <br /> |
| `pullSecrets` _[LocalObjectReference](https://pkg.go.dev/k8s.io/api/core/v1#LocalObjectReference) array_ | References to Secrets for pulling images from private registries. |  | Optional: \{\} <br /> |


#### ContainerTemplate



ContainerTemplate configures fields on the main Superset container.



_Appears in:_
- [PodTemplate](#podtemplate)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `resources` _[ResourceRequirements](https://pkg.go.dev/k8s.io/api/core/v1#ResourceRequirements)_ | Resource requirements (CPU, memory). |  | Optional: \{\} <br /> |
| `env` _[EnvVar](https://pkg.go.dev/k8s.io/api/core/v1#EnvVar) array_ | Environment variables. |  | Optional: \{\} <br /> |
| `envFrom` _[EnvFromSource](https://pkg.go.dev/k8s.io/api/core/v1#EnvFromSource) array_ | Environment variable sources (ConfigMaps, Secrets). |  | Optional: \{\} <br /> |
| `volumeMounts` _[VolumeMount](https://pkg.go.dev/k8s.io/api/core/v1#VolumeMount) array_ | Volume mounts for the main container. |  | Optional: \{\} <br /> |
| `securityContext` _[SecurityContext](https://pkg.go.dev/k8s.io/api/core/v1#SecurityContext)_ | Container-level security context. |  | Optional: \{\} <br /> |
| `command` _string array_ | Container entrypoint override. |  | Optional: \{\} <br /> |
| `args` _string array_ | Container arguments override. |  | Optional: \{\} <br /> |
| `livenessProbe` _[Probe](https://pkg.go.dev/k8s.io/api/core/v1#Probe)_ | Liveness probe; container is restarted when the probe fails. Set to \{\} to remove the operator default. |  | Optional: \{\} <br /> |
| `readinessProbe` _[Probe](https://pkg.go.dev/k8s.io/api/core/v1#Probe)_ | Readiness probe; pod is removed from Service endpoints when the probe fails. Set to \{\} to remove the operator default. |  | Optional: \{\} <br /> |
| `startupProbe` _[Probe](https://pkg.go.dev/k8s.io/api/core/v1#Probe)_ | Startup probe; liveness and readiness probes are deferred until this probe succeeds. Set to \{\} to remove the operator default. |  | Optional: \{\} <br /> |
| `lifecycle` _[Lifecycle](https://pkg.go.dev/k8s.io/api/core/v1#Lifecycle)_ | Lifecycle hooks for the main container. |  | Optional: \{\} <br /> |


#### DatabaseType

_Underlying type:_ _string_

DatabaseType selects the database engine for a SQLAlchemy connection.

_Validation:_
- Enum: [PostgreSQL MySQL]

_Appears in:_
- [MetastoreSpec](#metastorespec)

| Field | Description |
| --- | --- |
| `PostgreSQL` | DatabaseTypePostgreSQL selects PostgreSQL. |
| `MySQL` | DatabaseTypeMySQL selects MySQL. |


#### DeletionPolicy

_Underlying type:_ _string_

DeletionPolicy controls what happens to the corresponding Superset object when its CR is deleted.

_Validation:_
- Enum: [Retain]

_Appears in:_
- [SupersetDatabaseSpec](#supersetdatabasespec)
- [SupersetDatasetSpec](#supersetdatasetspec)

| Field | Description |
| --- | --- |
| `Retain` | DeletionPolicyRetain leaves the Superset-side object untouched when the CR is deleted. |


#### DeploymentTemplate



DeploymentTemplate configures Kubernetes Deployment-level fields for
operator-managed Deployments. Pod and container configuration is in
the sibling PodTemplate field.



_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [MaintenancePageSpec](#maintenancepagespec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [ScalableComponentSpec](#scalablecomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `revisionHistoryLimit` _integer_ | Number of old ReplicaSets to retain for rollback. |  | Optional: \{\} <br /> |
| `minReadySeconds` _integer_ | Minimum seconds a pod must be ready before considered available. |  | Optional: \{\} <br /> |
| `progressDeadlineSeconds` _integer_ | Maximum seconds for a deployment to make progress before considered failed. |  | Optional: \{\} <br /> |
| `strategy` _[DeploymentStrategy](https://pkg.go.dev/k8s.io/api/apps/v1#DeploymentStrategy)_ | Deployment update strategy. |  | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | Deployment metadata labels (merged with operator-managed labels which cannot be overridden). |  | Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | Deployment metadata annotations. |  | Optional: \{\} <br /> |


#### Environment

_Underlying type:_ _string_

Environment selects how strictly a Superset instance is validated.

_Validation:_
- Enum: [Development Staging Production]

_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description |
| --- | --- |
| `Development` | EnvironmentDevelopment permits plain text secrets, seeding, admin user, and load examples. |
| `Staging` | EnvironmentStaging enforces Secret references like Production but allows seeding. |
| `Production` | EnvironmentProduction rejects plain text secrets and disallows seeding. |


#### GatewaySpec



GatewaySpec defines HTTPRoute configuration.



_Appears in:_
- [NetworkingSpec](#networkingspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `gatewayRef` _[ParentReference](https://gateway-api.sigs.k8s.io/reference/spec/#gateway.networking.k8s.io/v1.ParentReference)_ | Reference to the Gateway resource to attach the HTTPRoute to. |  |  |
| `hostnames` _[Hostname](https://gateway-api.sigs.k8s.io/reference/spec/#gateway.networking.k8s.io/v1.Hostname) array_ | Hostnames for the HTTPRoute (e.g., "superset.example.com"). |  | Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | HTTPRoute annotations. |  | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | HTTPRoute labels. |  | Optional: \{\} <br /> |


#### GunicornSpec



GunicornSpec configures Gunicorn worker parameters for the web server.
Fields controlled by presets: workers, threads. When workerClass is set to
anything other than gthread, threads defaults to 1 instead of the preset value.
All other fields have static defaults independent of preset.



_Appears in:_
- [WebServerComponentSpec](#webservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `preset` _[Preset](#preset)_ | Preset controlling workers and threads defaults. Individual fields override preset-computed values. |  | Enum: [disabled conservative balanced performance aggressive] <br />Optional: \{\} <br /> |
| `workers` _integer_ | Number of Gunicorn worker processes. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `threads` _integer_ | Number of threads per worker (only effective with gthread worker class). |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `workerClass` _string_ | Gunicorn worker class (e.g. gthread, sync, gevent), passed to Gunicorn as-is. Defaults to gthread. |  | Optional: \{\} <br /> |
| `timeout` _integer_ | Request timeout in seconds. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `keepAlive` _integer_ | Keep-alive timeout in seconds for waiting for requests on a connection. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `maxRequests` _integer_ | Maximum requests per worker before recycling (0 = disabled). |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `maxRequestsJitter` _integer_ | Random jitter added to maxRequests to prevent thundering herd on worker recycling. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `limitRequestLine` _integer_ | Maximum size of HTTP request line in bytes (0 = unlimited). |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `limitRequestFieldSize` _integer_ | Maximum size of HTTP request header field in bytes (0 = unlimited). |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `logLevel` _string_ | Gunicorn log level (e.g. debug, info, warning), passed to Gunicorn as-is. Defaults to info. |  | Optional: \{\} <br /> |


#### ImageOverrideSpec



ImageOverrideSpec allows a component to override specific image fields.
Unset fields inherit from spec.image.



_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [ComponentSpec](#componentspec)
- [LifecycleSpec](#lifecyclespec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `tag` _string_ | Override the image tag for this component; inherits from spec.image.tag if omitted. |  | Optional: \{\} <br /> |
| `repository` _string_ | Override the image repository for this component; inherits from spec.image.repository if omitted. |  | Optional: \{\} <br /> |
| `pullPolicy` _[PullPolicy](https://pkg.go.dev/k8s.io/api/core/v1#PullPolicy)_ | Override the image pull policy for this component; inherits from spec.image.pullPolicy if omitted. |  | Enum: [Always IfNotPresent Never] <br />Optional: \{\} <br /> |


#### ImageSpec



ImageSpec defines the container image configuration.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `repository` _string_ | Container image repository. | apachesuperset.docker.scarf.sh/apache/superset | Optional: \{\} <br /> |
| `tag` _string_ | Image tag. |  | MinLength: 1 <br /> |
| `pullPolicy` _[PullPolicy](https://pkg.go.dev/k8s.io/api/core/v1#PullPolicy)_ | Image pull policy (IfNotPresent, Always, Never). | IfNotPresent | Optional: \{\} <br /> |
| `pullSecrets` _[LocalObjectReference](https://pkg.go.dev/k8s.io/api/core/v1#LocalObjectReference) array_ | References to Secrets for pulling images from private registries. |  | Optional: \{\} <br /> |


#### IngressHost



IngressHost defines a host rule for the Ingress.



_Appears in:_
- [IngressSpec](#ingressspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `host` _string_ | Hostname matched by this rule. Empty matches all hosts. |  | Optional: \{\} <br /> |
| `paths` _[IngressPath](#ingresspath) array_ | Paths routed to the web server for this host. When empty, the host gets the default per-component routes. |  | Optional: \{\} <br /> |


#### IngressPath



IngressPath defines a path rule for an Ingress host.



_Appears in:_
- [IngressHost](#ingresshost)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `path` _string_ | URL path matched by this rule. | / |  |
| `pathType` _[PathType](https://pkg.go.dev/k8s.io/api/networking/v1#PathType)_ | How the path is matched (Prefix, Exact, or ImplementationSpecific). | Prefix | Optional: \{\} <br /> |


#### IngressSpec



IngressSpec defines Ingress configuration.



_Appears in:_
- [NetworkingSpec](#networkingspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `className` _string_ | IngressClass name (e.g., "nginx") that determines which controller processes this Ingress. |  | Optional: \{\} <br /> |
| `host` _string_ | Primary hostname for the Ingress rule (e.g., "superset.example.com"). |  | Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | Ingress annotations (e.g., for TLS, auth, or controller-specific configuration). |  | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | Ingress labels. |  | Optional: \{\} <br /> |
| `hosts` _[IngressHost](#ingresshost) array_ | Additional host/path rules beyond the primary host. |  | Optional: \{\} <br /> |
| `tls` _[IngressTLS](https://pkg.go.dev/k8s.io/api/networking/v1#IngressTLS) array_ | TLS configuration (certificate secrets and hostnames). |  | Optional: \{\} <br /> |


#### InitTaskSpec



InitTaskSpec defines the application initialization task.
Triggers on config changes and upstream task re-execution.



_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |
| `adminUser` _[AdminUserSpec](#adminuserspec)_ | Admin user to create during initialization. Only allowed in Development mode. When set, the operator appends a superset fab create-admin step to the init command. |  | Optional: \{\} <br /> |
| `loadExamples` _boolean_ | Load example dashboards and data during initialization. Only allowed in Development mode. When true, the operator appends a superset load-examples step to the init command. |  | Optional: \{\} <br /> |


#### LifecyclePhase

_Underlying type:_ _string_

LifecyclePhase is the current step of the lifecycle pipeline.

_Validation:_
- Enum: [Seeding Draining Migrating Rotating Initializing Restoring Complete Blocked AwaitingApproval]

_Appears in:_
- [LifecycleStatus](#lifecyclestatus)

| Field | Description |
| --- | --- |
| `Seeding` | LifecyclePhaseSeeding means the seed task is running. |
| `Draining` | LifecyclePhaseDraining means components are being scaled down before lifecycle tasks. |
| `Migrating` | LifecyclePhaseMigrating means the migrate task is running. |
| `Rotating` | LifecyclePhaseRotating means the rotate task is running. |
| `Initializing` | LifecyclePhaseInitializing means the init task is running. |
| `Restoring` | LifecyclePhaseRestoring means lifecycle tasks finished and components are being brought back up. |
| `Complete` | LifecyclePhaseComplete means all enabled lifecycle tasks have completed. |
| `Blocked` | LifecyclePhaseBlocked means a lifecycle task failed and blocks progress. |
| `AwaitingApproval` | LifecyclePhaseAwaitingApproval means a supervised upgrade is waiting for approval. |


#### LifecycleSpec



LifecycleSpec defines lifecycle management configuration for database migrations
and application initialization tasks.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `upgradeMode` _[UpgradeMode](#upgrademode)_ | UpgradeMode controls whether upgrades require manual approval. Automatic runs immediately on image change; Supervised waits for an approval annotation matching the recorded upgrade token before proceeding. | Automatic | Enum: [Automatic Supervised] <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Set to true to skip all lifecycle tasks entirely. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image override for lifecycle task Jobs. |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod and container template for lifecycle task Jobs. |  | Optional: \{\} <br /> |
| `podRetention` _[PodRetentionSpec](#podretentionspec)_ | Retention policy for completed lifecycle task Jobs and their Pods. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-lifecycle raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Bootstrap script for lifecycle migrate, rotate, and init task Jobs. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for lifecycle tasks. |  | Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | Per-lifecycle SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely). |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Log level for all lifecycle tasks. Overrides spec.logLevel. A changed level applies on each task's next run; it does not re-run tasks. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `maintenancePage` _[MaintenancePageSpec](#maintenancepagespec)_ | MaintenancePage configures a lightweight maintenance page served during lifecycle drain and task execution. Presence enables the feature when a drain will actually run and an existing web-server workload is present. In managed mode (no image override), an nginx:alpine container serves a default or custom HTML page. In custom mode (image set), the user's image handles serving, and content fields are passed as env vars. |  | Optional: \{\} <br /> |
| `seed` _[SeedTaskSpec](#seedtaskspec)_ | Seed configures database seeding from an external source before running migrations. The seed target is always spec.metastore. Only allowed in Development or Staging mode. |  | Optional: \{\} <br /> |
| `migrate` _[MigrateTaskSpec](#migratetaskspec)_ | Database migration task configuration. |  | Optional: \{\} <br /> |
| `rotate` _[RotateTaskSpec](#rotatetaskspec)_ | Secret key rotation task configuration. Runs after migrate and before init. Presence enables the task; absence disables it. |  | Optional: \{\} <br /> |
| `init` _[InitTaskSpec](#inittaskspec)_ | Application initialization task configuration. |  | Optional: \{\} <br /> |


#### LifecycleStatus



LifecycleStatus tracks the current lifecycle task execution state.



_Appears in:_
- [SupersetStatus](#supersetstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `phase` _[LifecyclePhase](#lifecyclephase)_ | Phase of the lifecycle: Seeding, Draining, Migrating, Rotating, Initializing, Restoring, Complete, Blocked, AwaitingApproval. |  | Enum: [Seeding Draining Migrating Rotating Initializing Restoring Complete Blocked AwaitingApproval] <br />Optional: \{\} <br /> |
| `maintenanceActive` _boolean_ | MaintenanceActive indicates the maintenance page is currently serving traffic via the web-server Service. |  | Optional: \{\} <br /> |
| `lastCompletedChecksums` _object (keys:string, values:string)_ | LastCompletedChecksums maps task type to its task checksum at last successful completion. Used to detect input drift when task status refs are absent. |  | Optional: \{\} <br /> |
| `seed` _[TaskRefStatus](#taskrefstatus)_ | Seed task status summary. |  | Optional: \{\} <br /> |
| `migrate` _[TaskRefStatus](#taskrefstatus)_ | Migrate task status summary. |  | Optional: \{\} <br /> |
| `rotate` _[TaskRefStatus](#taskrefstatus)_ | Rotate task status summary. |  | Optional: \{\} <br /> |
| `init` _[TaskRefStatus](#taskrefstatus)_ | Init task status summary. |  | Optional: \{\} <br /> |
| `upgrade` _[UpgradeContext](#upgradecontext)_ | Upgrade context (populated during active upgrade). |  | Optional: \{\} <br /> |


#### LogLevel

_Underlying type:_ _string_

LogLevel is the Superset application log level. The operator maps it onto
each Python component's logging mechanism.

_Validation:_
- Enum: [debug info warning error critical]

_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [LifecycleSpec](#lifecyclespec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)

| Field | Description |
| --- | --- |
| `critical` | Output critical errors only. |
| `error` | Output errors and above. |
| `warning` | Output warnings and above. |
| `info` | Output informational logs and above (default). |
| `debug` | Enables debug logs and above. |


#### MaintenancePageSpec



MaintenancePageSpec configures a lightweight maintenance page served while
components are drained for lifecycle tasks. The page is only started when a
drain will actually run and an existing web-server workload is present.
Supports two modes:
  - Managed (default): uses nginx:alpine with operator-generated HTML and nginx config.
  - Custom (image set): user provides their own image/command; content fields
    are passed as SUPERSET_OPERATOR__MAINTENANCE_* env vars.



_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `title` _string_ | Title displayed on the maintenance page heading (managed mode). In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_TITLE. |  | Optional: \{\} <br /> |
| `message` _string_ | Message displayed below the title (managed mode). In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_MESSAGE. |  | Optional: \{\} <br /> |
| `body` _string_ | Full HTML page content. When set in managed mode, title and message are ignored and this value is served as the complete page. In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_BODY. |  | Optional: \{\} <br /> |
| `image` _[ContainerImageSpec](#containerimagespec)_ | Image for the maintenance page container. When set, switches to custom mode: no nginx config is injected, and the user's image is responsible for serving HTTP traffic on the web-server port (default 8088). The port must match the web-server Service's target port since the maintenance page takes over that Service during lifecycle tasks. When unset, defaults to nginx:alpine (managed mode). Partial specs (e.g., only `tag` set) inherit the nginx default for the omitted fields. |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Number of maintenance page pod replicas. | 1 | Optional: \{\} <br /> |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment-level overrides for the maintenance page (strategy, revision history). For pod-level settings, use PodTemplate. |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template for the maintenance page pod. |  | Optional: \{\} <br /> |


#### McpServerComponentSpec



McpServerComponentSpec defines the MCP server component on the parent CRD.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-component raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for this component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level for this component. Overrides spec.logLevel; defaults to info when neither is set. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `service` _[ComponentServiceSpec](#componentservicespec)_ | Service configuration (type, port, annotations). |  | Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely). |  | Optional: \{\} <br /> |


#### MetastoreSpec



MetastoreSpec defines the database connection for Superset's metastore.
Either a URI (passthrough) or structured fields (host, database, etc.) can be used.
They are mutually exclusive.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `uri` _string_ | Full SQLAlchemy database URI. Mutually exclusive with structured fields and uriFrom. In Staging or Production, CRD validation rejects plain text URIs — use uriFrom to reference a Kubernetes Secret. |  | Optional: \{\} <br /> |
| `uriFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the full SQLAlchemy URI. Mutually exclusive with uri and structured fields. |  | Optional: \{\} <br /> |
| `type` _[DatabaseType](#databasetype)_ | Database type. Determines the SQLAlchemy dialect and default driver. | PostgreSQL | Enum: [PostgreSQL MySQL] <br />Optional: \{\} <br /> |
| `driver` _string_ | SQLAlchemy driver name for structured mode. When omitted, PostgreSQL uses psycopg2 and MySQL uses mysqldb. Set this to a driver installed in the Superset image, such as psycopg, pg8000, pymysql, or mysqlconnector. The operator selects the SQLAlchemy scheme only; it does not install Python driver packages into the image. |  | Pattern: `^[A-Za-z0-9_]+$` <br />Optional: \{\} <br /> |
| `host` _string_ | Database hostname. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `hostFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database hostname. Mutually exclusive with host. |  | Optional: \{\} <br /> |
| `port` _integer_ | Database port. Defaults per type (5432 for PostgreSQL, 3306 for MySQL). |  | Maximum: 65535 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `portFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database port as a decimal string. Mutually exclusive with port. |  | Optional: \{\} <br /> |
| `database` _string_ | Database name. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `databaseFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database name. Mutually exclusive with database. |  | Optional: \{\} <br /> |
| `username` _string_ | Database username. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `usernameFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database username. Mutually exclusive with username. |  | Optional: \{\} <br /> |
| `password` _string_ | Database password. In Staging or Production, CRD validation rejects plain text passwords — use passwordFrom to reference a Kubernetes Secret. |  | Optional: \{\} <br /> |
| `passwordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the database password. Mutually exclusive with password. |  | Optional: \{\} <br /> |
| `connection` _[ConnectionSpec](#connectionspec)_ | Common Connection configuration elements currently includes (Host, Port, Database, Username, Password) |  | Optional: \{\} <br /> |
| `createDatabase` _boolean_ | CreateDatabase, when true, instructs the operator to attach a one-shot init container to the migrate Job that issues `CREATE DATABASE` against the server before `superset db upgrade` runs. Existing databases are detected and the step becomes a no-op. Requires the configured metastore user to hold CREATEDB (PostgreSQL) or CREATE (MySQL) privilege on the server. Only valid with structured metastore (host, database, and username, supplied literally or through their From selectors); rejected when uri or uriFrom is set. |  | Optional: \{\} <br /> |


#### MigrateTaskSpec



MigrateTaskSpec defines the database migration task.
Triggers on image tag changes and upstream task re-execution.



_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |


#### MonitoringSpec



MonitoringSpec defines Prometheus monitoring configuration.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `serviceMonitor` _[ServiceMonitorSpec](#servicemonitorspec)_ | Prometheus ServiceMonitor for the web server. Requires the prometheus-operator CRDs. |  | Optional: \{\} <br /> |


#### NetworkPolicySpec



NetworkPolicySpec defines network segmentation configuration.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `extraIngress` _[NetworkPolicyIngressRule](https://pkg.go.dev/k8s.io/api/networking/v1#NetworkPolicyIngressRule) array_ | Additional ingress rules appended to the operator-generated NetworkPolicy (e.g., allow traffic from monitoring namespace). |  | Optional: \{\} <br /> |
| `extraEgress` _[NetworkPolicyEgressRule](https://pkg.go.dev/k8s.io/api/networking/v1#NetworkPolicyEgressRule) array_ | Additional egress rules appended to the operator-generated NetworkPolicy. |  | Optional: \{\} <br /> |


#### NetworkingSpec



NetworkingSpec defines external access configuration.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `gateway` _[GatewaySpec](#gatewayspec)_ | Gateway API HTTPRoute configuration. |  | Optional: \{\} <br /> |
| `ingress` _[IngressSpec](#ingressspec)_ | Ingress configuration. |  | Optional: \{\} <br /> |


#### PDBSpec



PDBSpec configures a PodDisruptionBudget.



_Appears in:_
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [ScalableComponentSpec](#scalablecomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `minAvailable` _[IntOrString](https://pkg.go.dev/k8s.io/apimachinery/pkg/util/intstr#IntOrString)_ | Minimum pods that must remain available during voluntary disruptions. Mutually exclusive with maxUnavailable. |  | Optional: \{\} <br /> |
| `maxUnavailable` _[IntOrString](https://pkg.go.dev/k8s.io/apimachinery/pkg/util/intstr#IntOrString)_ | Maximum pods allowed to be unavailable during voluntary disruptions. Mutually exclusive with minAvailable. |  | Optional: \{\} <br /> |


#### PodRetentionPolicy

_Underlying type:_ _string_

PodRetentionPolicy selects which lifecycle task Jobs and Pods are kept after completion.

_Validation:_
- Enum: [Delete Retain RetainOnFailure]

_Appears in:_
- [PodRetentionSpec](#podretentionspec)

| Field | Description |
| --- | --- |
| `Delete` | PodRetentionPolicyDelete removes Jobs and Pods after completion. |
| `Retain` | PodRetentionPolicyRetain keeps all Jobs and Pods. |
| `RetainOnFailure` | PodRetentionPolicyRetainOnFailure keeps only failed Jobs and Pods. |


#### PodRetentionSpec



PodRetentionSpec defines retention behavior for lifecycle task Jobs and their Pods.



_Appears in:_
- [LifecycleSpec](#lifecyclespec)
- [SeedTaskSpec](#seedtaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `policy` _[PodRetentionPolicy](#podretentionpolicy)_ | Retention policy: Delete removes Jobs and Pods after completion, Retain keeps all, RetainOnFailure (the default) keeps only failed Jobs and Pods for debugging and deletes successful ones to reduce noise. Retained Jobs and Pods are automatically deleted when the task is reset or disabled, and garbage-collected when the parent Superset CR is deleted. | RetainOnFailure | Enum: [Delete Retain RetainOnFailure] <br />Optional: \{\} <br /> |


#### PodTemplate



PodTemplate configures Kubernetes PodSpec fields for the pod template.



_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [LifecycleSpec](#lifecyclespec)
- [MaintenancePageSpec](#maintenancepagespec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [ScalableComponentSpec](#scalablecomponentspec)
- [SeedTaskSpec](#seedtaskspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `annotations` _object (keys:string, values:string)_ | Pod annotations. |  | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | Pod labels (merged with operator-managed labels which cannot be overridden). |  | Optional: \{\} <br /> |
| `affinity` _[Affinity](https://pkg.go.dev/k8s.io/api/core/v1#Affinity)_ | Pod affinity and anti-affinity rules for scheduling. |  | Optional: \{\} <br /> |
| `tolerations` _[Toleration](https://pkg.go.dev/k8s.io/api/core/v1#Toleration) array_ | Tolerations for scheduling on tainted nodes. |  | Optional: \{\} <br /> |
| `nodeSelector` _object (keys:string, values:string)_ | Node labels for constraining pod scheduling. |  | Optional: \{\} <br /> |
| `topologySpreadConstraints` _[TopologySpreadConstraint](https://pkg.go.dev/k8s.io/api/core/v1#TopologySpreadConstraint) array_ | Topology spread constraints for distributing pods across failure domains. |  | Optional: \{\} <br /> |
| `hostAliases` _[HostAlias](https://pkg.go.dev/k8s.io/api/core/v1#HostAlias) array_ | Entries added to /etc/hosts in pod containers. |  | Optional: \{\} <br /> |
| `podSecurityContext` _[PodSecurityContext](https://pkg.go.dev/k8s.io/api/core/v1#PodSecurityContext)_ | Pod-level security context (runAsUser, fsGroup, seccomp, etc.). |  | Optional: \{\} <br /> |
| `priorityClassName` _string_ | Priority class name for pod scheduling priority and preemption. |  | Optional: \{\} <br /> |
| `volumes` _[Volume](https://pkg.go.dev/k8s.io/api/core/v1#Volume) array_ | Additional volumes for the pod (mounted via container.volumeMounts). |  | Optional: \{\} <br /> |
| `sidecars` _[Container](https://pkg.go.dev/k8s.io/api/core/v1#Container) array_ | Sidecar containers added alongside the main Superset container. |  | Optional: \{\} <br /> |
| `initContainers` _[Container](https://pkg.go.dev/k8s.io/api/core/v1#Container) array_ | Init containers run before the main container starts. |  | Optional: \{\} <br /> |
| `terminationGracePeriodSeconds` _integer_ | Grace period for pod termination in seconds. |  | Optional: \{\} <br /> |
| `dnsPolicy` _[DNSPolicy](https://pkg.go.dev/k8s.io/api/core/v1#DNSPolicy)_ | DNS policy for pods. |  | Optional: \{\} <br /> |
| `dnsConfig` _[PodDNSConfig](https://pkg.go.dev/k8s.io/api/core/v1#PodDNSConfig)_ | Custom DNS configuration for pods. |  | Optional: \{\} <br /> |
| `runtimeClassName` _string_ | RuntimeClass for pods. |  | Optional: \{\} <br /> |
| `shareProcessNamespace` _boolean_ | Share a single process namespace between all containers in a pod. |  | Optional: \{\} <br /> |
| `enableServiceLinks` _boolean_ | Controls whether service environment variables are injected into pods. |  | Optional: \{\} <br /> |
| `resources` _[ResourceRequirements](https://pkg.go.dev/k8s.io/api/core/v1#ResourceRequirements)_ | Pod-level resource requirements (CPU, memory). When set, defines the total resources for the entire pod, enabling resource sharing among containers. Requires Kubernetes 1.34+ with the PodLevelResources feature gate. |  | Optional: \{\} <br /> |
| `container` _[ContainerTemplate](#containertemplate)_ | Main container configuration. |  | Optional: \{\} <br /> |


#### Preset

_Underlying type:_ _string_

Preset selects a sizing profile for Gunicorn, Celery worker, or SQLAlchemy pool settings.

_Validation:_
- Enum: [disabled conservative balanced performance aggressive]

_Appears in:_
- [CeleryWorkerProcessSpec](#celeryworkerprocessspec)
- [GunicornSpec](#gunicornspec)
- [SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)

| Field | Description |
| --- | --- |
| `disabled` | PresetDisabled suppresses operator-computed settings. |
| `conservative` | PresetConservative minimizes resource usage. |
| `balanced` | PresetBalanced is the default sizing profile. |
| `performance` | PresetPerformance favors throughput over resource usage. |
| `aggressive` | PresetAggressive maximizes throughput. |


#### RotateTaskSpec



RotateTaskSpec defines the secret key rotation task.
Runs superset re-encrypt-secrets between migrate and init when the
secret key is rotated. Requires previousSecretKey or previousSecretKeyFrom
to be set on the parent spec.



_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |


#### SQLAlchemyEngineOptionsSpec



SQLAlchemyEngineOptionsSpec configures the SQLAlchemy connection pool.
Fields controlled by presets: poolClass (NullPool vs QueuePool), poolSize, maxOverflow.
Static defaults: poolRecycle=3600, poolPrePing=false.



_Appears in:_
- [CeleryBeatComponentSpec](#celerybeatcomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [LifecycleSpec](#lifecyclespec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `preset` _[Preset](#preset)_ | Preset for connection pool behavior. "disabled" suppresses rendering entirely. "conservative" uses NullPool (no persistent connections). "balanced" through "aggressive" use QueuePool with increasing pool sizes. Individual fields override preset-computed values. |  | Enum: [disabled conservative balanced performance aggressive] <br />Optional: \{\} <br /> |
| `poolSize` _integer_ | Number of persistent connections in the pool. Overrides preset calculation. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `maxOverflow` _integer_ | Maximum overflow connections beyond poolSize (-1 = unlimited). |  | Optional: \{\} <br /> |
| `poolRecycle` _integer_ | Connection max-age in seconds before recycling. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `poolPrePing` _boolean_ | Verify connections are alive before use. |  | Optional: \{\} <br /> |
| `poolTimeout` _integer_ | Seconds to wait for a connection from the pool before giving up. |  | Minimum: 0 <br />Optional: \{\} <br /> |


#### ScalableComponentSpec



ScalableComponentSpec provides deployment template and scaling fields.
Embedded by scalable components (WebServer, CeleryWorker, CeleryFlower,
WebsocketServer, McpServer). CeleryBeat uses DeploymentTemplate and
PodTemplate directly; lifecycle tasks use PodTemplate only.



_Appears in:_
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |


#### ScalingMode

_Underlying type:_ _string_

ScalingMode selects who manages a component Deployment's replica count.

_Validation:_
- Enum: [Operator External]

_Appears in:_
- [CeleryFlowerComponentSpec](#celeryflowercomponentspec)
- [CeleryWorkerComponentSpec](#celeryworkercomponentspec)
- [McpServerComponentSpec](#mcpservercomponentspec)
- [ScalableComponentSpec](#scalablecomponentspec)
- [SupersetSpec](#supersetspec)
- [WebServerComponentSpec](#webservercomponentspec)
- [WebsocketServerComponentSpec](#websocketservercomponentspec)

| Field | Description |
| --- | --- |
| `Operator` | ScalingModeOperator sets the replica count from replicas or autoscaling. |
| `External` | ScalingModeExternal leaves the replica count to an external controller, such as a KEDA ScaledObject or a user-managed HorizontalPodAutoscaler. |


#### SchedulableBaseTaskSpec



SchedulableBaseTaskSpec extends BaseTaskSpec with cron-based scheduling.
Tasks that embed this type can be periodically re-executed without external
triggers. The schedule is additive to the manual trigger field.



_Appears in:_
- [SeedTaskSpec](#seedtaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |
| `cronSchedule` _string_ | CronSchedule is a cron expression that triggers periodic re-execution of this task and all downstream tasks. When the clock crosses a cron boundary, the task checksum changes and the lifecycle pipeline re-runs. Uses standard cron syntax with 5 to 7 whitespace-separated fields: the 5-field form is "minute hour day-of-month month day-of-week"; an optional leading seconds field and/or trailing year field extend it to 6 or 7 fields. Examples: "0 2 * * *" (daily 2 AM UTC), "0 */6 * * *" (every 6 hours), "30 1 * * 1" (Mondays 1:30 AM UTC), "*/30 * * * * *" (every 30 seconds). Predefined schedules (e.g. "@daily") are not accepted; use an explicit field form. Pattern validation rejects only malformed *shape* at admission (e.g. fewer than five or more than seven fields, disallowed characters); out-of-range values like "99 99 99 99 99" still pass admission and are caught by the runtime parser, which blocks the lifecycle pipeline with an InvalidCronSchedule condition until the expression is corrected. |  | MaxLength: 256 <br />MinLength: 9 <br />Pattern: `^[A-Za-z0-9*/,?-]+(\s+[A-Za-z0-9*/,?-]+)\{4,6\}$` <br />Optional: \{\} <br /> |


#### SecretJSONPathSpec



SecretJSONPathSpec maps a Superset JSONPath to a Secret value.



_Appears in:_
- [SupersetDatabaseSpec](#supersetdatabasespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `jsonPath` _string_ | JSONPath is the path in the imported asset (for example $.parameters). |  | MinLength: 1 Pattern: `^\$([.][A-Za-z_][A-Za-z0-9_]*\|\[[^]]+\])*$` <br /> |
| `valueFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | ValueFrom references the secret value to inject at JSONPath. |  |  |


#### SeedSourceSpec



SeedSourceSpec defines the source database connection for seeding. The
source uses the same database type as the target (metastore.type).



_Appears in:_
- [SeedTaskSpec](#seedtaskspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `type` _string_ | Database type: PostgreSQL (default) or MySQL. | PostgreSQL | Enum: [PostgreSQL MySQL] <br />Optional: \{\} <br /> |
| `connection` _[ConnectionSpec](#connectionspec)_ | Connection specification, includes host, port, database, username and password |  | Optional: \{\} <br /> |
| `host` _string_ | Source database hostname. Mutually exclusive with hostFrom. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `hostFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the source database hostname. Mutually exclusive with host. |  | Optional: \{\} <br /> |
| `port` _integer_ | Source database port. Defaults to 5432 (PostgreSQL) or 3306 (MySQL) based on metastore.type. |  | Maximum: 65535 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `portFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the source database port as a decimal string. Mutually exclusive with port. |  | Optional: \{\} <br /> |
| `database` _string_ | Database name on the source server. Mutually exclusive with databaseFrom. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `databaseFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the source database name. Mutually exclusive with database. |  | Optional: \{\} <br /> |
| `username` _string_ | Username for the source database (should have read-only access). Mutually exclusive with usernameFrom. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `usernameFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the source database username. Mutually exclusive with username. |  | Optional: \{\} <br /> |
| `password` _string_ | Password for the source database (Development mode only). In Staging, use passwordFrom to reference a Kubernetes Secret. |  | Optional: \{\} <br /> |
| `passwordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | PasswordFrom references a Secret containing the source database password. |  | Optional: \{\} <br /> |


#### SeedTaskSpec



SeedTaskSpec configures database seeding from an external source into
this CR's metastore. Runs before migrate and init tasks. The seed target
is always spec.metastore — the metastore user must have CREATEDB rights.
Only allowed in Development or Staging mode.
Triggers on source config changes and the trigger field (inherited from BaseTaskSpec).



_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `command` _string array_ | Command override for the task Job. |  | Optional: \{\} <br /> |
| `trigger` _string_ | Trigger is an opaque string. Changing its value forces a re-run of this task and all downstream tasks. Use a timestamp, UUID, or CI build ID. |  | Optional: \{\} <br /> |
| `requiresDrain` _boolean_ | RequiresDrain controls whether components must be drained before this task runs. When true, the operator removes component workloads before executing the task Job, preventing database connection conflicts. Drain is skipped when the task is already complete for the current checksum, or when no configured component has desired replicas greater than zero. Defaults vary per task type: true for seed, migrate, and rotate; false for init. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Duration)_ | Maximum timeout per attempt. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of retries before permanent failure. | 3 | Minimum: 1 <br />Optional: \{\} <br /> |
| `disabled` _boolean_ | Disabled skips this task entirely when true. |  | Optional: \{\} <br /> |
| `cronSchedule` _string_ | CronSchedule is a cron expression that triggers periodic re-execution of this task and all downstream tasks. When the clock crosses a cron boundary, the task checksum changes and the lifecycle pipeline re-runs. Uses standard cron syntax with 5 to 7 whitespace-separated fields: the 5-field form is "minute hour day-of-month month day-of-week"; an optional leading seconds field and/or trailing year field extend it to 6 or 7 fields. Examples: "0 2 * * *" (daily 2 AM UTC), "0 */6 * * *" (every 6 hours), "30 1 * * 1" (Mondays 1:30 AM UTC), "*/30 * * * * *" (every 30 seconds). Predefined schedules (e.g. "@daily") are not accepted; use an explicit field form. Pattern validation rejects only malformed *shape* at admission (e.g. fewer than five or more than seven fields, disallowed characters); out-of-range values like "99 99 99 99 99" still pass admission and are caught by the runtime parser, which blocks the lifecycle pipeline with an InvalidCronSchedule condition until the expression is corrected. |  | MaxLength: 256 <br />MinLength: 9 <br />Pattern: `^[A-Za-z0-9*/,?-]+(\s+[A-Za-z0-9*/,?-]+)\{4,6\}$` <br />Optional: \{\} <br /> |
| `source` _[SeedSourceSpec](#seedsourcespec)_ | Source database to seed from (typically production, read-only user). |  |  |
| `excludeTables` _string array_ | Tables to exclude entirely from the dump (schema and data). |  | Optional: \{\} <br /> |
| `excludeTableData` _string array_ | Tables where schema is dumped but data is not. Useful for large tables needed by migrations but not for testing (e.g., "logs", "query"). |  | Optional: \{\} <br /> |
| `postSeedSQL` _string array_ | SQL statements to execute against the target database after seeding. Useful for sanitizing seeded data (e.g., disabling alerts, deleting OAuth tokens, masking PII). |  | Optional: \{\} <br /> |
| `image` _[ContainerImageSpec](#containerimagespec)_ | Image for the seed Job. Defaults to postgres:17-alpine (PostgreSQL) or mysql:8.4 (MySQL) based on metastore.type. Partial specs (e.g., only `tag` set) inherit the type-appropriate default for omitted fields. |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod and container template for the seed task Job. |  | Optional: \{\} <br /> |
| `podRetention` _[PodRetentionSpec](#podretentionspec)_ | Retention policy for completed seed Jobs and their Pods. |  | Optional: \{\} <br /> |


#### ServiceAccountSpec



ServiceAccountSpec defines ServiceAccount configuration.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `create` _boolean_ | When true (default), the operator creates a ServiceAccount. When false, it references an existing one. |  | Optional: \{\} <br /> |
| `name` _string_ | ServiceAccount name. Created by the operator when create=true; must pre-exist when create=false. |  | Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | ServiceAccount annotations (e.g., for IAM role bindings on cloud platforms). |  | Optional: \{\} <br /> |


#### ServiceMonitorSpec



ServiceMonitorSpec defines the ServiceMonitor configuration.



_Appears in:_
- [MonitoringSpec](#monitoringspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `interval` _string_ | Scrape interval (e.g., "30s"). How often Prometheus scrapes the web server metrics endpoint. | 30s | Optional: \{\} <br /> |
| `labels` _object (keys:string, values:string)_ | Labels for Prometheus ServiceMonitor discovery (must match your Prometheus selector). |  | Optional: \{\} <br /> |
| `scrapeTimeout` _string_ | Maximum time to wait for a scrape response before timing out. |  | Optional: \{\} <br /> |


#### Superset



Superset is the top-level resource representing a complete Superset deployment.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `superset.apache.org/v1alpha1` | | |
| `kind` _string_ | `Superset` | | |
| `metadata` _[ObjectMeta](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#ObjectMeta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `spec` _[SupersetSpec](#supersetspec)_ |  |  |  |
| `status` _[SupersetStatus](#supersetstatus)_ |  |  |  |


#### SupersetAPIAuthSpec



SupersetAPIAuthSpec contains credentials used only to authenticate to the
Superset REST API. Both values must be supplied through Kubernetes Secrets.



_Appears in:_
- [SupersetDatabaseSpec](#supersetdatabasespec)
- [SupersetDatasetSpec](#supersetdatasetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `usernameFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | UsernameFrom references the Superset API username. |  |  |
| `passwordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | PasswordFrom references the Superset API password. |  |  |


#### SupersetDatabase



SupersetDatabase describes a database asset managed in a Superset instance.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `superset.apache.org/v1alpha1` | | |
| `kind` _string_ | `SupersetDatabase` | | |
| `metadata` _[ObjectMeta](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#ObjectMeta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `spec` _[SupersetDatabaseSpec](#supersetdatabasespec)_ |  |  |  |
| `status` _[SupersetDatabaseStatus](#supersetdatabasestatus)_ |  |  |  |


#### SupersetDatabaseRef



SupersetDatabaseRef references a SupersetDatabase resource in the same namespace.



_Appears in:_
- [SupersetDatasetSpec](#supersetdatasetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | Name of the target SupersetDatabase CR. |  | MinLength: 1 <br /> |


#### SupersetDatabaseSpec



SupersetDatabaseSpec defines a database asset imported into Superset.



_Appears in:_
- [SupersetDatabase](#supersetdatabase)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `supersetRef` _[SupersetRef](#supersetref)_ | SupersetRef identifies the Superset instance that receives this database. |  |  |
| `apiAuth` _[SupersetAPIAuthSpec](#supersetapiauthspec)_ | APIAuth contains Secret references for Superset REST API authentication. |  |  |
| `name` _string_ | Name is the database display name in Superset. |  | MinLength: 1 <br /> |
| `engine` _string_ | Engine is the SQLAlchemy dialect (for example postgresql or mysql+pymysql). Required when uriFrom supplies a full URI. |  | Optional: \{\} <br /> |
| `connection` _[ConnectionSpec](#connectionspec)_ | Connection supplies structured database connection settings. Mutually exclusive with uriFrom. |  | Optional: \{\} <br /> |
| `uriFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | URIFrom references a Secret key containing the complete SQLAlchemy URI. Plaintext URI values are intentionally unsupported. |  | Optional: \{\} <br /> |
| `encryptedExtraFrom` _[SecretJSONPathSpec](#secretjsonpathspec) array_ | EncryptedExtraFrom maps encrypted_extra fields to Secret keys. Requires Superset 6.1.0 or later. |  | Optional: \{\} <br /> |
| `sshTunnelFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | SSHTunnelFrom references the serialized SSH tunnel configuration. |  | Optional: \{\} <br /> |
| `sshTunnelPasswordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | SSHTunnelPasswordFrom supplies the SSH tunnel password. |  | Optional: \{\} <br /> |
| `sshTunnelPrivateKeyFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | SSHTunnelPrivateKeyFrom supplies the SSH private key. |  | Optional: \{\} <br /> |
| `sshTunnelPrivateKeyPasswordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | SSHTunnelPrivateKeyPasswordFrom supplies the private key password. |  | Optional: \{\} <br /> |
| `allowDml` _boolean_ | AllowDml permits write statements from SQL Lab. |  | Optional: \{\} <br /> |
| `fileUpload` _boolean_ | FileUpload permits file uploads to this database. |  | Optional: \{\} <br /> |
| `exposeInSqlLab` _boolean_ | ExposeInSqllab makes the database selectable in SQL Lab. |  | Optional: \{\} <br /> |
| `impersonateUser` _boolean_ | ImpersonateUser enables user impersonation where supported. |  | Optional: \{\} <br /> |
| `deletionPolicy` _[DeletionPolicy](#deletionpolicy)_ | DeletionPolicy is Retain: deleting this CR leaves the Superset asset intact. | Retain | Enum: [Retain] <br />Optional: \{\} <br /> |


#### SupersetDatabaseStatus



SupersetDatabaseStatus is the observed state of a database import.



_Appears in:_
- [SupersetDatabase](#supersetdatabase)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `uuid` _string_ | UUID is generated by the operator and remains stable across retries. |  | Optional: \{\} <br /> |
| `observedGeneration` _integer_ | ObservedGeneration is the latest spec generation processed. |  | Optional: \{\} <br /> |
| `checksum` _string_ | Checksum identifies the configuration currently being imported or last imported successfully. |  | Optional: \{\} <br /> |
| `jobName` _string_ | JobName is the stable import Job name currently being tracked. |  | Optional: \{\} <br /> |
| `jobUID` _string_ | JobUID prevents confusing a retry with an older Job of the same name. |  | Optional: \{\} <br /> |
| `retryCount` _integer_ | RetryCount is the number of failed import attempts for the current spec. |  | Optional: \{\} <br /> |
| `conditions` _[Condition](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Condition) array_ | Conditions describe import availability and errors. |  | Optional: \{\} <br /> |


#### SupersetDataset



SupersetDataset describes a dataset asset managed in Superset.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `superset.apache.org/v1alpha1` | | |
| `kind` _string_ | `SupersetDataset` | | |
| `metadata` _[ObjectMeta](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#ObjectMeta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `spec` _[SupersetDatasetSpec](#supersetdatasetspec)_ |  |  |  |
| `status` _[SupersetDatasetStatus](#supersetdatasetstatus)_ |  |  |  |


#### SupersetDatasetSpec



SupersetDatasetSpec defines a dataset asset imported into Superset.



_Appears in:_
- [SupersetDataset](#supersetdataset)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `supersetRef` _[SupersetRef](#supersetref)_ | SupersetRef identifies the Superset instance that receives this dataset. |  |  |
| `databaseRef` _[SupersetDatabaseRef](#supersetdatabaseref)_ | DatabaseRef identifies the imported SupersetDatabase resource. |  |  |
| `apiAuth` _[SupersetAPIAuthSpec](#supersetapiauthspec)_ | APIAuth contains Secret references for Superset REST API authentication. |  |  |
| `tableName` _string_ | TableName is the table name registered as a dataset in Superset. |  | MinLength: 1 <br /> |
| `sql` _string_ | SQL defines a virtual dataset query. Omit it for a physical table. |  | Optional: \{\} <br /> |
| `schema` _string_ | Schema identifies the table schema. |  | Optional: \{\} <br /> |
| `catalog` _string_ | Catalog identifies the table catalog when supported by the database. |  | Optional: \{\} <br /> |
| `extra` _string_ | Extra contains supported Superset dataset metadata and options. |  | Optional: \{\} <br /> |
| `deletionPolicy` _[DeletionPolicy](#deletionpolicy)_ | DeletionPolicy is Retain: deleting this CR leaves the Superset asset intact. | Retain | Enum: [Retain] <br />Optional: \{\} <br /> |


#### SupersetDatasetStatus



SupersetDatasetStatus is the observed state of a dataset import.



_Appears in:_
- [SupersetDataset](#supersetdataset)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `uuid` _string_ | UUID is generated by the operator and remains stable across retries. |  | Optional: \{\} <br /> |
| `observedGeneration` _integer_ | ObservedGeneration is the latest spec generation processed. |  | Optional: \{\} <br /> |
| `checksum` _string_ | Checksum identifies the configuration currently being imported or last imported successfully. |  | Optional: \{\} <br /> |
| `jobName` _string_ | JobName is the stable import Job name currently being tracked. |  | Optional: \{\} <br /> |
| `jobUID` _string_ | JobUID prevents confusing a retry with an older Job of the same name. |  | Optional: \{\} <br /> |
| `retryCount` _integer_ | RetryCount is the number of failed import attempts for the current spec. |  | Optional: \{\} <br /> |
| `conditions` _[Condition](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Condition) array_ | Conditions describe import availability and errors. |  | Optional: \{\} <br /> |


#### SupersetPhase

_Underlying type:_ _string_

SupersetPhase is the high-level phase of a Superset instance.

_Validation:_
- Enum: [Initializing Upgrading Running Degraded Suspended Blocked AwaitingApproval]

_Appears in:_
- [SupersetStatus](#supersetstatus)

| Field | Description |
| --- | --- |
| `Initializing` | SupersetPhaseInitializing means lifecycle tasks are running for a new instance. |
| `Upgrading` | SupersetPhaseUpgrading means lifecycle tasks are running for an image change. |
| `Running` | SupersetPhaseRunning means all enabled components are ready. |
| `Degraded` | SupersetPhaseDegraded means one or more components are not ready. |
| `Suspended` | SupersetPhaseSuspended means reconciliation is suspended. |
| `Blocked` | SupersetPhaseBlocked means a lifecycle task failed and blocks progress. |
| `AwaitingApproval` | SupersetPhaseAwaitingApproval means a supervised upgrade is waiting for approval. |


#### SupersetRef



SupersetRef references a Superset resource in the same namespace



_Appears in:_
- [SupersetDatabaseSpec](#supersetdatabasespec)
- [SupersetDatasetSpec](#supersetdatasetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | Name of the target Superset CR. |  | MinLength: 1 <br /> |


#### SupersetSpec



SupersetSpec defines the desired state of a Superset deployment.



_Appears in:_
- [Superset](#superset)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `image` _[ImageSpec](#imagespec)_ | Image configuration inherited by all components. |  |  |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template defaults inherited by all components (field-level merge). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template defaults inherited by all components (field-level merge). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Default replica count for all scalable components; per-component replicas override this. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | Default autoscaling for all scalable components (component-level overrides this). |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Default scaling mode for all scalable components (component-level overrides this). External leaves replica counts to an external controller such as KEDA; see the component field. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | Default pod disruption budget for all scalable components (component-level overrides this). |  | Optional: \{\} <br /> |
| `environment` _[Environment](#environment)_ | Environment mode: "Development", "Staging", or "Production". Controls validation strictness. In Production mode, CRD validation rejects plain text secrets and disallows seeding. In Staging mode, secrets are enforced (like Production) but seeding is allowed. In Development mode, plain text secrets, seeding, admin user, and load examples are all permitted. | Production | Enum: [Development Staging Production] <br />Optional: \{\} <br /> |
| `secretKey` _string_ | Plain text secret key for session signing. Only allowed in Development mode. In Staging or Production, use secretKeyFrom to reference a Kubernetes Secret. |  | Optional: \{\} <br /> |
| `secretKeyFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the secret key for session signing. Mutually exclusive with secretKey. |  | Optional: \{\} <br /> |
| `previousSecretKey` _string_ | Plain text previous secret key for key rotation. Only allowed in Development mode. When set, rendered as PREVIOUS_SECRET_KEY in superset_config.py for all Python components, enabling fallback decryption during key transitions. |  | Optional: \{\} <br /> |
| `previousSecretKeyFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the previous secret key for rotation. Mutually exclusive with previousSecretKey. |  | Optional: \{\} <br /> |
| `metastore` _[MetastoreSpec](#metastorespec)_ | Metastore database connection configuration. |  | Optional: \{\} <br /> |
| `valkey` _[ValkeySpec](#valkeyspec)_ | Valkey cache, broker, and results backend configuration. |  | Optional: \{\} <br /> |
| `config` _string_ | Raw Python appended after operator-generated superset_config.py. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Shell script mounted as superset_bootstrap.sh and sourced before the default command for Python components and lifecycle tasks. This is trusted executable input; prefer custom images for production dependency installs. Per-component bootstrapScript overrides this value. Set an override to an empty string to disable inherited bootstrap for that component. |  | Optional: \{\} <br /> |
| `featureFlags` _object (keys:string, values:boolean)_ | Feature flags toggled in superset_config.py via FEATURE_FLAGS = \{...\}. Keys conventionally use UPPER_SNAKE_CASE (e.g. ALERT_REPORTS); values are booleans. |  | Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | SQLAlchemy engine options for connection pooling. Inherited by all Python components; per-component sqlaEngineOptions overrides this entirely. When unset, the operator computes balanced defaults per component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level inherited by the Python components and lifecycle tasks. Per-component and lifecycle logLevel override it. Defaults to info when unset. The websocket server ignores it; set its level in websocketServer.config.logLevel. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `webServer` _[WebServerComponentSpec](#webservercomponentspec)_ | Web server (gunicorn) component. Presence enables it; absence disables. |  | Optional: \{\} <br /> |
| `celeryWorker` _[CeleryWorkerComponentSpec](#celeryworkercomponentspec)_ | Celery async task worker component. Uses spec.valkey as broker/backend when set; otherwise the broker must be configured manually via spec.config. |  | Optional: \{\} <br /> |
| `celeryBeat` _[CeleryBeatComponentSpec](#celerybeatcomponentspec)_ | Celery periodic task scheduler (singleton, always 1 replica). Uses spec.valkey as broker/backend when set; otherwise the broker must be configured manually via spec.config. |  | Optional: \{\} <br /> |
| `celeryFlower` _[CeleryFlowerComponentSpec](#celeryflowercomponentspec)_ | Celery Flower monitoring UI component. |  | Optional: \{\} <br /> |
| `websocketServer` _[WebsocketServerComponentSpec](#websocketservercomponentspec)_ | WebSocket server for real-time updates (Node.js, no Python config). Experimental: the websocket server is not yet well supported and is pending security hardening — it may exhibit gaps in the operator (e.g. unvalidated gateway/ingress routing) or upstream in the Superset/websocket image. It requires a custom Node.js image. Treat it as subject to change and avoid enabling it in production until it is hardened. |  | Optional: \{\} <br /> |
| `mcpServer` _[McpServerComponentSpec](#mcpservercomponentspec)_ | FastMCP server component for AI tooling integration. |  | Optional: \{\} <br /> |
| `lifecycle` _[LifecycleSpec](#lifecyclespec)_ | Lifecycle configuration (database migration, init, upgrade mode). |  | Optional: \{\} <br /> |
| `networking` _[NetworkingSpec](#networkingspec)_ | Networking configuration (Ingress or Gateway API). |  | Optional: \{\} <br /> |
| `monitoring` _[MonitoringSpec](#monitoringspec)_ | Monitoring configuration. |  | Optional: \{\} <br /> |
| `networkPolicy` _[NetworkPolicySpec](#networkpolicyspec)_ | Network policy configuration. |  | Optional: \{\} <br /> |
| `serviceAccount` _[ServiceAccountSpec](#serviceaccountspec)_ | ServiceAccount configuration. |  | Optional: \{\} <br /> |
| `suspend` _boolean_ | Suspend stops reconciliation when true. |  | Optional: \{\} <br /> |
| `forceReload` _string_ | ForceReload is an opaque string injected into all pod templates. Changing its value triggers a rolling restart of all components. Use a timestamp or incrementing value (e.g. "2026-04-24T12:00:00Z") to force a restart after rotating referenced Secrets. |  | Optional: \{\} <br /> |


#### SupersetStatus



SupersetStatus defines the observed state of Superset.



_Appears in:_
- [Superset](#superset)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `conditions` _[Condition](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Condition) array_ | Standard Kubernetes conditions describing the Superset's state. |  | Optional: \{\} <br /> |
| `observedGeneration` _integer_ | Most recent metadata.generation the operator has reconciled. |  | Optional: \{\} <br /> |
| `ready` _string_ | Ready summarizes ready component replicas across all enabled components in "ready/desired" format. |  | Optional: \{\} <br /> |
| `components` _[ComponentStatusMap](#componentstatusmap)_ | Per-component workload status. |  | Optional: \{\} <br /> |
| `lifecycle` _[LifecycleStatus](#lifecyclestatus)_ | Lifecycle tracks the current lifecycle state. |  | Optional: \{\} <br /> |
| `lastLifecycleImage` _string_ | Last image (repository:tag) that successfully completed the lifecycle. Used to detect image changes on subsequent reconciles. |  | Optional: \{\} <br /> |
| `tag` _string_ | Tag is the resolved image tag currently reconciled. |  | Optional: \{\} <br /> |
| `configChecksum` _string_ | Checksum of the shared configuration inputs (secret key, metastore, Valkey, config, and worker presets) last reconciled. |  | Optional: \{\} <br /> |
| `phase` _[SupersetPhase](#supersetphase)_ | High-level phase. |  | Enum: [Initializing Upgrading Running Degraded Suspended Blocked AwaitingApproval] <br />Optional: \{\} <br /> |


#### TaskRefStatus



TaskRefStatus holds the projected status summary of a lifecycle task.



_Appears in:_
- [LifecycleStatus](#lifecyclestatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `state` _[TaskState](#taskstate)_ | Current state of the task. |  | Enum: [Pending Running Complete Failed] <br />Optional: \{\} <br /> |
| `startedAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | When the current task run started. |  | Optional: \{\} <br /> |
| `completedAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | When the task last reached a terminal state. |  | Optional: \{\} <br /> |
| `attempts` _integer_ | Number of attempts made for the current task inputs. |  | Optional: \{\} <br /> |
| `maxRetries` _integer_ | Maximum number of attempts before the task is considered permanently failed. |  | Optional: \{\} <br /> |
| `image` _string_ | Image (repository:tag) of the task Job's main container. |  | Optional: \{\} <br /> |
| `message` _string_ | Human-readable detail about the task state. Failure messages are redacted and truncated. |  | Optional: \{\} <br /> |
| `nextAttemptAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | NextAttemptAt is the earliest time the operator may retry this task after a failure or timeout. |  | Optional: \{\} <br /> |
| `desiredChecksum` _string_ | DesiredChecksum is the checksum for the task inputs the operator is currently trying to execute. |  | Optional: \{\} <br /> |
| `completedChecksum` _string_ | CompletedChecksum is the task input checksum that last reached a terminal Complete or Failed state. |  | Optional: \{\} <br /> |
| `conditions` _[Condition](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Condition) array_ | Task-level conditions. |  | Optional: \{\} <br /> |
| `lastScheduledAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | LastScheduledAt is the cron tick that triggered the most recent scheduled run. |  | Optional: \{\} <br /> |
| `nextScheduleAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | NextScheduleAt is the next future cron tick when the schedule will fire. |  | Optional: \{\} <br /> |


#### TaskState

_Underlying type:_ _string_

TaskState is the execution state of a lifecycle task.

_Validation:_
- Enum: [Pending Running Complete Failed]

_Appears in:_
- [TaskRefStatus](#taskrefstatus)

| Field | Description |
| --- | --- |
| `Pending` | TaskStatePending means the task has not started yet. |
| `Running` | TaskStateRunning means the task Job is running. |
| `Complete` | TaskStateComplete means the task Job succeeded. |
| `Failed` | TaskStateFailed means the task Job failed. |


#### UpgradeContext



UpgradeContext tracks the current upgrade operation.



_Appears in:_
- [LifecycleStatus](#lifecyclestatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `fromTag` _string_ | FromTag is the image tag previously reconciled. |  | Optional: \{\} <br /> |
| `toTag` _string_ | ToTag is the image tag being reconciled. |  | Optional: \{\} <br /> |
| `approvalToken` _string_ | ApprovalToken is the annotation value required to approve this exact upgrade transition. |  | Optional: \{\} <br /> |
| `startedAt` _[Time](https://pkg.go.dev/k8s.io/apimachinery/pkg/apis/meta/v1#Time)_ | When the operator first observed this upgrade. |  | Optional: \{\} <br /> |


#### UpgradeMode

_Underlying type:_ _string_

UpgradeMode controls whether lifecycle upgrades require manual approval.

_Validation:_
- Enum: [Automatic Supervised]

_Appears in:_
- [LifecycleSpec](#lifecyclespec)

| Field | Description |
| --- | --- |
| `Automatic` | UpgradeModeAutomatic runs lifecycle tasks immediately on image change. |
| `Supervised` | UpgradeModeSupervised waits for an approval annotation before running lifecycle tasks. |


#### ValkeyCacheSpec



ValkeyCacheSpec tunes a Superset Flask-Caching backend backed by Valkey.



_Appears in:_
- [ValkeySpec](#valkeyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `disabled` _boolean_ | Disable this cache section. When true, the operator does not render this config — Superset falls back to its built-in default. |  | Optional: \{\} <br /> |
| `database` _integer_ | Valkey database number. |  | Optional: \{\} <br /> |
| `keyPrefix` _string_ | Cache key prefix. |  | MaxLength: 128 <br />Pattern: `^[A-Za-z0-9._:-]*$` <br />Optional: \{\} <br /> |
| `defaultTimeout` _integer_ | Default cache timeout in seconds. |  | Optional: \{\} <br /> |


#### ValkeyCelerySpec



ValkeyCelerySpec tunes a Celery Valkey connection.



_Appears in:_
- [ValkeySpec](#valkeyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `disabled` _boolean_ | Disable this Celery backend. When true, the operator does not render this config. |  | Optional: \{\} <br /> |
| `database` _integer_ | Valkey database number. |  | Optional: \{\} <br /> |


#### ValkeyResultsBackendSpec



ValkeyResultsBackendSpec tunes the SQL Lab async results backend.



_Appears in:_
- [ValkeySpec](#valkeyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `disabled` _boolean_ | Disable the results backend. When true, the operator does not render this config. |  | Optional: \{\} <br /> |
| `database` _integer_ | Valkey database number. |  | Optional: \{\} <br /> |
| `keyPrefix` _string_ | Cache key prefix for results. |  | MaxLength: 128 <br />Pattern: `^[A-Za-z0-9._:-]*$` <br />Optional: \{\} <br /> |


#### ValkeySSLSpec



ValkeySSLSpec configures TLS for the Valkey connection.



_Appears in:_
- [ValkeySpec](#valkeyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `certRequired` _string_ | Certificate verification mode, passed to the Valkey client as ssl_cert_reqs (e.g. required, optional, none). | required | Optional: \{\} <br /> |
| `keyFile` _string_ | Path to the client private key file (for mTLS). |  | Optional: \{\} <br /> |
| `certFile` _string_ | Path to the client certificate file (for mTLS). |  | Optional: \{\} <br /> |
| `caCertFile` _string_ | Path to the CA certificate file for server verification. |  | Optional: \{\} <br /> |


#### ValkeySpec



ValkeySpec configures Valkey as the shared cache backend, Celery message
broker, and SQL Lab results backend for Superset. When set, all sections
are enabled with sensible defaults — only host or hostFrom is required.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `host` _string_ | Valkey server hostname. Mutually exclusive with hostFrom. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `hostFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the Valkey server hostname. Mutually exclusive with host. |  | Optional: \{\} <br /> |
| `port` _integer_ | Valkey server port. Defaults to 6379 at runtime when neither port nor portFrom is set. |  | Maximum: 65535 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `portFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the Valkey server port as a decimal string. Mutually exclusive with port. |  | Optional: \{\} <br /> |
| `username` _string_ | Valkey username. Useful for Redis ACL or managed Redis-compatible services. |  | Optional: \{\} <br /> |
| `usernameFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the Valkey username. Mutually exclusive with username. |  | Optional: \{\} <br /> |
| `password` _string_ | Plain text password. Only allowed in Development mode — use passwordFrom in Staging or Production. |  | Optional: \{\} <br /> |
| `passwordFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing the Valkey password. Mutually exclusive with password. |  | Optional: \{\} <br /> |
| `ssl` _[ValkeySSLSpec](#valkeysslspec)_ | SSL/TLS configuration. When set, enables SSL for the Valkey connection. |  | Optional: \{\} <br /> |
| `cache` _[ValkeyCacheSpec](#valkeycachespec)_ | General cache (CACHE_CONFIG). Default: db=1, prefix="superset_", timeout=300s. |  | Optional: \{\} <br /> |
| `dataCache` _[ValkeyCacheSpec](#valkeycachespec)_ | Data/query results cache (DATA_CACHE_CONFIG). Default: db=2, prefix="superset_data_", timeout=86400s. |  | Optional: \{\} <br /> |
| `filterStateCache` _[ValkeyCacheSpec](#valkeycachespec)_ | Dashboard filter state cache (FILTER_STATE_CACHE_CONFIG). Default: db=3, prefix="superset_filter_", timeout=3600s. |  | Optional: \{\} <br /> |
| `exploreFormDataCache` _[ValkeyCacheSpec](#valkeycachespec)_ | Chart builder form state cache (EXPLORE_FORM_DATA_CACHE_CONFIG). Default: db=4, prefix="superset_explore_", timeout=3600s. |  | Optional: \{\} <br /> |
| `thumbnailCache` _[ValkeyCacheSpec](#valkeycachespec)_ | Thumbnail cache (THUMBNAIL_CACHE_CONFIG). Default: db=5, prefix="superset_thumbnail_", timeout=3600s. |  | Optional: \{\} <br /> |
| `distributedCoordination` _[ValkeyCacheSpec](#valkeycachespec)_ | Distributed coordination backend (DISTRIBUTED_COORDINATION_CONFIG). Backs real-time pub/sub messaging, atomic distributed locks, and Global Task Framework signaling. Recommended for production deployments. Default: db=7, prefix="coordination_", timeout=300s. |  | Optional: \{\} <br /> |
| `celeryBroker` _[ValkeyCelerySpec](#valkeyceleryspec)_ | Celery broker (CeleryConfig.broker_url). Default: db=0. |  | Optional: \{\} <br /> |
| `celeryResultBackend` _[ValkeyCelerySpec](#valkeyceleryspec)_ | Celery result backend (CeleryConfig.result_backend). Default: db=0. |  | Optional: \{\} <br /> |
| `resultsBackend` _[ValkeyResultsBackendSpec](#valkeyresultsbackendspec)_ | SQL Lab async results backend (RESULTS_BACKEND). Default: db=6, prefix="superset_results_". |  | Optional: \{\} <br /> |


#### WebServerComponentSpec



WebServerComponentSpec defines the web server component on the parent CRD.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _string_ | Per-component raw Python appended after top-level config. |  | Optional: \{\} <br /> |
| `bootstrapScript` _string_ | Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an empty string to disable inherited bootstrap for this component. |  | Optional: \{\} <br /> |
| `logLevel` _[LogLevel](#loglevel)_ | Superset app log level for this component. Overrides spec.logLevel; defaults to info when neither is set. |  | Enum: [debug info warning error critical] <br />Optional: \{\} <br /> |
| `service` _[ComponentServiceSpec](#componentservicespec)_ | Service configuration (type, port, annotations). |  | Optional: \{\} <br /> |
| `gunicorn` _[GunicornSpec](#gunicornspec)_ | Gunicorn worker configuration. Controls worker processes, threads, and related parameters. |  | Optional: \{\} <br /> |
| `sqlaEngineOptions` _[SQLAlchemyEngineOptionsSpec](#sqlalchemyengineoptionsspec)_ | Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely). |  | Optional: \{\} <br /> |


#### WebsocketServerComponentSpec



WebsocketServerComponentSpec defines the websocket server component on the parent CRD.
The websocket server is a Node.js app — the default Superset image does not contain
websocket_server.js, so an image override is required.

Experimental: this component is not yet well supported. It requires a custom
Node.js image, and path-based gateway/ingress routing to it has not been
validated. The shape and behavior may change in a future release.



_Appears in:_
- [SupersetSpec](#supersetspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `deploymentTemplate` _[DeploymentTemplate](#deploymenttemplate)_ | Deployment template (Deployment-level configuration). |  | Optional: \{\} <br /> |
| `podTemplate` _[PodTemplate](#podtemplate)_ | Pod template (Pod and container configuration). |  | Optional: \{\} <br /> |
| `replicas` _integer_ | Desired replica count; overridden by autoscaling when active. Defaults to spec.replicas if unset. |  | Optional: \{\} <br /> |
| `autoscaling` _[AutoscalingSpec](#autoscalingspec)_ | HorizontalPodAutoscaler configuration. When set, the HPA manages replica count. Overrides spec.autoscaling. |  | Optional: \{\} <br /> |
| `scalingMode` _[ScalingMode](#scalingmode)_ | Who manages the Deployment replica count. Operator (default) applies replicas or autoscaling. External hands it to an external controller such as a KEDA ScaledObject: the operator keeps the live replica count, creates no HorizontalPodAutoscaler, and ignores spec.replicas and spec.autoscaling. Overrides spec.scalingMode; set Operator to opt one component out of a top-level External. |  | Enum: [Operator External] <br />Optional: \{\} <br /> |
| `podDisruptionBudget` _[PDBSpec](#pdbspec)_ | PodDisruptionBudget for protecting availability during voluntary disruptions. Overrides spec.podDisruptionBudget. |  | Optional: \{\} <br /> |
| `image` _[ImageOverrideSpec](#imageoverridespec)_ | Image tag and/or repository overrides; inherits from spec.image if unset. |  | Optional: \{\} <br /> |
| `config` _[JSON](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.31/#json-v1-apiextensions-k8s-io)_ | Inline config.json content for the websocket server. Only allowed in Development mode because this config commonly contains jwtSecret or Redis credentials. In Production, use configFrom to mount an existing Secret key. |  | Type: object <br />Optional: \{\} <br /> |
| `configFrom` _[SecretKeySelector](https://pkg.go.dev/k8s.io/api/core/v1#SecretKeySelector)_ | Reference to a Secret key containing websocket server config.json. The operator mounts the selected key at /home/superset-websocket/config.json without reading or copying the Secret. |  | Optional: \{\} <br /> |
| `service` _[ComponentServiceSpec](#componentservicespec)_ | Service configuration (type, port, annotations). |  | Optional: \{\} <br /> |


