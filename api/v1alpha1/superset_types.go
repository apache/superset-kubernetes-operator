/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// Environment selects how strictly a Superset instance is validated.
// +kubebuilder:validation:Enum=Development;Staging;Production
type Environment string

const (
	// EnvironmentDevelopment permits plain text secrets, seeding, admin user, and load examples.
	EnvironmentDevelopment Environment = "Development"
	// EnvironmentStaging enforces Secret references like Production but allows seeding.
	EnvironmentStaging Environment = "Staging"
	// EnvironmentProduction rejects plain text secrets and disallows seeding.
	EnvironmentProduction Environment = "Production"
)

// SupersetSpec defines the desired state of a Superset deployment.
// +kubebuilder:validation:XValidation:rule="has(self.secretKey) != has(self.secretKeyFrom)",message="exactly one of secretKey (dev only) or secretKeyFrom must be set"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.secretKey)",message="secretKey is only allowed when environment is Development; use secretKeyFrom in Staging or Production"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.metastore) || !has(self.metastore.uri)",message="metastore.uri is only allowed when environment is Development; use metastore.uriFrom in Staging or Production"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.metastore) || !has(self.metastore.password)",message="metastore.password is only allowed when environment is Development; use metastore.passwordFrom in Staging or Production"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.valkey) || !has(self.valkey.password)",message="valkey.password is only allowed when environment is Development; use valkey.passwordFrom in Staging or Production"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.lifecycle) || !has(self.lifecycle.init) || !has(self.lifecycle.init.adminUser)",message="lifecycle.init.adminUser is only allowed when environment is Development"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.lifecycle) || !has(self.lifecycle.init) || !has(self.lifecycle.init.loadExamples)",message="lifecycle.init.loadExamples is only allowed when environment is Development"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.websocketServer) || !has(self.websocketServer.config)",message="websocketServer.config is only allowed when environment is Development; use websocketServer.configFrom to reference a Secret in Staging or Production"
// +kubebuilder:validation:XValidation:rule="!has(self.networking) || !has(self.networking.ingress) || has(self.webServer)",message="spec.networking.ingress requires spec.webServer to be set (it provides the catch-all '/' route; other components are routed by path)"
// +kubebuilder:validation:XValidation:rule="!has(self.networking) || !has(self.networking.gateway) || has(self.webServer) || has(self.websocketServer) || has(self.mcpServer) || has(self.celeryFlower)",message="spec.networking.gateway requires at least one component with a routable service (webServer, websocketServer, mcpServer, or celeryFlower)"
// +kubebuilder:validation:XValidation:rule="!has(self.monitoring) || !has(self.monitoring.serviceMonitor) || has(self.webServer)",message="spec.monitoring.serviceMonitor requires spec.webServer to be set (scrapes the web server service)"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && (self.environment == 'Development' || self.environment == 'Staging')) || !has(self.lifecycle) || !has(self.lifecycle.seed) || (has(self.lifecycle.seed.disabled) && self.lifecycle.seed.disabled)",message="lifecycle.seed is only allowed when environment is Development or Staging; seeding performs a destructive DROP DATABASE on the target metastore"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.lifecycle) || !has(self.lifecycle.seed) || !has(self.lifecycle.seed.source) || !has(self.lifecycle.seed.source.password)",message="lifecycle.seed.source.password is only allowed when environment is Development; use lifecycle.seed.source.passwordFrom in Staging"
// +kubebuilder:validation:XValidation:rule="!has(self.lifecycle) || !has(self.lifecycle.seed) || (has(self.lifecycle.seed.disabled) && self.lifecycle.seed.disabled) || (has(self.metastore) && (has(self.metastore.host) || has(self.metastore.hostFrom)))",message="lifecycle.seed requires structured metastore configuration (host or hostFrom must be set)"
// +kubebuilder:validation:XValidation:rule="(has(self.environment) && self.environment == 'Development') || !has(self.previousSecretKey)",message="previousSecretKey is only allowed when environment is Development; use previousSecretKeyFrom in Staging or Production"
// +kubebuilder:validation:XValidation:rule="!has(self.previousSecretKey) || !has(self.previousSecretKeyFrom)",message="previousSecretKey and previousSecretKeyFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.lifecycle) || !has(self.lifecycle.rotate) || (has(self.lifecycle.rotate.disabled) && self.lifecycle.rotate.disabled) || has(self.previousSecretKey) || has(self.previousSecretKeyFrom)",message="lifecycle.rotate requires previousSecretKey (dev) or previousSecretKeyFrom to be set"
// +kubebuilder:validation:XValidation:rule="!has(self.scalingMode) || self.scalingMode != 'External' || (!has(self.replicas) && !has(self.autoscaling))",message="replicas and autoscaling cannot be set when scalingMode is External"
// +kubebuilder:validation:XValidation:rule="!has(self.webServer) || (has(self.webServer.scalingMode) ? self.webServer.scalingMode : (has(self.scalingMode) ? self.scalingMode : 'Operator')) != 'External' || (!has(self.webServer.replicas) && !has(self.webServer.autoscaling))",message="webServer.replicas and webServer.autoscaling cannot be set when its effective scalingMode is External; set webServer.scalingMode: Operator to opt out of a top-level External"
// +kubebuilder:validation:XValidation:rule="!has(self.celeryWorker) || (has(self.celeryWorker.scalingMode) ? self.celeryWorker.scalingMode : (has(self.scalingMode) ? self.scalingMode : 'Operator')) != 'External' || (!has(self.celeryWorker.replicas) && !has(self.celeryWorker.autoscaling))",message="celeryWorker.replicas and celeryWorker.autoscaling cannot be set when its effective scalingMode is External; set celeryWorker.scalingMode: Operator to opt out of a top-level External"
// +kubebuilder:validation:XValidation:rule="!has(self.celeryFlower) || (has(self.celeryFlower.scalingMode) ? self.celeryFlower.scalingMode : (has(self.scalingMode) ? self.scalingMode : 'Operator')) != 'External' || (!has(self.celeryFlower.replicas) && !has(self.celeryFlower.autoscaling))",message="celeryFlower.replicas and celeryFlower.autoscaling cannot be set when its effective scalingMode is External; set celeryFlower.scalingMode: Operator to opt out of a top-level External"
// +kubebuilder:validation:XValidation:rule="!has(self.websocketServer) || (has(self.websocketServer.scalingMode) ? self.websocketServer.scalingMode : (has(self.scalingMode) ? self.scalingMode : 'Operator')) != 'External' || (!has(self.websocketServer.replicas) && !has(self.websocketServer.autoscaling))",message="websocketServer.replicas and websocketServer.autoscaling cannot be set when its effective scalingMode is External; set websocketServer.scalingMode: Operator to opt out of a top-level External"
// +kubebuilder:validation:XValidation:rule="!has(self.mcpServer) || (has(self.mcpServer.scalingMode) ? self.mcpServer.scalingMode : (has(self.scalingMode) ? self.scalingMode : 'Operator')) != 'External' || (!has(self.mcpServer.replicas) && !has(self.mcpServer.autoscaling))",message="mcpServer.replicas and mcpServer.autoscaling cannot be set when its effective scalingMode is External; set mcpServer.scalingMode: Operator to opt out of a top-level External"
// +kubebuilder:validation:XValidation:rule="!has(self.lifecycle) || !has(self.lifecycle.backup) || (has(self.lifecycle.backup.disabled) && self.lifecycle.backup.disabled) || (has(self.lifecycle.backup.command) && size(self.lifecycle.backup.command) > 0) || (has(self.metastore) && (has(self.metastore.host) || has(self.metastore.hostFrom)))",message="lifecycle.backup with the default command requires structured metastore configuration (host or hostFrom must be set); set lifecycle.backup.command to back up a uri/uriFrom metastore"
// +kubebuilder:validation:XValidation:rule="!has(self.lifecycle) || !has(self.lifecycle.backup) || (has(self.lifecycle.backup.disabled) && self.lifecycle.backup.disabled) || !has(self.lifecycle.seed) || (has(self.lifecycle.seed.disabled) && self.lifecycle.seed.disabled)",message="lifecycle.backup and lifecycle.seed are mutually exclusive; a seeded database is reproducible from the seed source"
type SupersetSpec struct {
	// Image configuration inherited by all components.
	Image ImageSpec `json:"image"`

	// Deployment template defaults inherited by all components (field-level merge).
	// +optional
	DeploymentTemplate *DeploymentTemplate `json:"deploymentTemplate,omitempty"`
	// Pod template defaults inherited by all components (field-level merge).
	// +optional
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`
	// Default replica count for all scalable components; per-component replicas override this.
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// Default autoscaling for all scalable components (component-level overrides this).
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
	// Default scaling mode for all scalable components (component-level overrides this).
	// External leaves replica counts to an external controller such as KEDA; see the component field.
	// +optional
	ScalingMode *ScalingMode `json:"scalingMode,omitempty"`
	// Default pod disruption budget for all scalable components (component-level overrides this).
	// +optional
	PodDisruptionBudget *PDBSpec `json:"podDisruptionBudget,omitempty"`

	// Environment mode: "Development", "Staging", or "Production". Controls validation strictness.
	// In Production mode, CRD validation rejects plain text secrets and disallows seeding.
	// In Staging mode, secrets are enforced (like Production) but seeding is allowed.
	// In Development mode, plain text secrets, seeding, admin user, and load examples are all permitted.
	// +optional
	// +kubebuilder:default=Production
	Environment *Environment `json:"environment,omitempty"`

	// Plain text secret key for session signing. Only allowed in Development mode.
	// In Staging or Production, use secretKeyFrom to reference a Kubernetes Secret.
	// +optional
	SecretKey *string `json:"secretKey,omitempty"`

	// Reference to a Secret key containing the secret key for session signing.
	// Mutually exclusive with secretKey.
	// +optional
	SecretKeyFrom *corev1.SecretKeySelector `json:"secretKeyFrom,omitempty"`

	// Plain text previous secret key for key rotation. Only allowed in Development mode.
	// When set, rendered as PREVIOUS_SECRET_KEY in superset_config.py for all
	// Python components, enabling fallback decryption during key transitions.
	// +optional
	PreviousSecretKey *string `json:"previousSecretKey,omitempty"`

	// Reference to a Secret key containing the previous secret key for rotation.
	// Mutually exclusive with previousSecretKey.
	// +optional
	PreviousSecretKeyFrom *corev1.SecretKeySelector `json:"previousSecretKeyFrom,omitempty"`

	// Metastore database connection configuration.
	// +optional
	Metastore *MetastoreSpec `json:"metastore,omitempty"`

	// Valkey cache, broker, and results backend configuration.
	// +optional
	Valkey *ValkeySpec `json:"valkey,omitempty"`

	// Raw Python appended after operator-generated superset_config.py.
	// +optional
	Config *string `json:"config,omitempty"`

	// Shell script mounted as superset_bootstrap.sh and sourced before the
	// default command for Python components and lifecycle tasks. This is trusted
	// executable input; prefer custom images for production dependency installs.
	// Per-component bootstrapScript overrides this value. Set an override to an
	// empty string to disable inherited bootstrap for that component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`

	// Feature flags toggled in superset_config.py via FEATURE_FLAGS = {...}.
	// Keys conventionally use UPPER_SNAKE_CASE (e.g. ALERT_REPORTS); values are booleans.
	// +optional
	FeatureFlags map[string]bool `json:"featureFlags,omitempty"`

	// SQLAlchemy engine options for connection pooling. Inherited by all Python
	// components; per-component sqlaEngineOptions overrides this entirely.
	// When unset, the operator computes balanced defaults per component.
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`

	// Superset app log level inherited by the Python components and lifecycle
	// tasks. Per-component and lifecycle logLevel override it. Defaults to info
	// when unset. The websocket server ignores it; set its level in
	// websocketServer.config.logLevel.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`

	// Web server (gunicorn) component. Presence enables it; absence disables.
	// +optional
	WebServer *WebServerComponentSpec `json:"webServer,omitempty"`
	// Celery async task worker component. Uses spec.valkey as broker/backend when set;
	// otherwise the broker must be configured manually via spec.config.
	// +optional
	CeleryWorker *CeleryWorkerComponentSpec `json:"celeryWorker,omitempty"`
	// Celery periodic task scheduler (singleton, always 1 replica). Uses spec.valkey
	// as broker/backend when set; otherwise the broker must be configured manually
	// via spec.config.
	// +optional
	CeleryBeat *CeleryBeatComponentSpec `json:"celeryBeat,omitempty"`
	// Celery Flower monitoring UI component.
	// +optional
	CeleryFlower *CeleryFlowerComponentSpec `json:"celeryFlower,omitempty"`
	// WebSocket server for real-time updates (Node.js, no Python config).
	// Experimental: the websocket server is not yet well supported and is
	// pending security hardening — it may exhibit gaps in the operator (e.g.
	// unvalidated gateway/ingress routing) or upstream in the Superset/websocket
	// image. It requires a custom Node.js image. Treat it as subject to change
	// and avoid enabling it in production until it is hardened.
	// +optional
	WebsocketServer *WebsocketServerComponentSpec `json:"websocketServer,omitempty"`
	// FastMCP server component for AI tooling integration.
	// +optional
	McpServer *McpServerComponentSpec `json:"mcpServer,omitempty"`

	// Lifecycle configuration (database migration, init, upgrade mode).
	// +optional
	Lifecycle *LifecycleSpec `json:"lifecycle,omitempty"`

	// Networking configuration (Ingress or Gateway API).
	// +optional
	Networking *NetworkingSpec `json:"networking,omitempty"`

	// Monitoring configuration.
	// +optional
	Monitoring *MonitoringSpec `json:"monitoring,omitempty"`

	// Network policy configuration.
	// +optional
	NetworkPolicy *NetworkPolicySpec `json:"networkPolicy,omitempty"`

	// ServiceAccount configuration.
	// +optional
	ServiceAccount *ServiceAccountSpec `json:"serviceAccount,omitempty"`

	// Suspend stops reconciliation when true.
	// +optional
	Suspend *bool `json:"suspend,omitempty"`

	// ForceReload is an opaque string injected into all pod templates. Changing its value
	// triggers a rolling restart of all components. Use a timestamp or incrementing value
	// (e.g. "2026-04-24T12:00:00Z") to force a restart after rotating referenced Secrets.
	// +optional
	ForceReload string `json:"forceReload,omitempty"`
}

// --- Component specs (on parent CRD) ---

// WebServerComponentSpec defines the web server component on the parent CRD.
type WebServerComponentSpec struct {
	ScalableComponentSpec `json:",inline"`
	ComponentSpec         `json:",inline"`
	// Per-component raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`
	// Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an
	// empty string to disable inherited bootstrap for this component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`
	// Superset app log level for this component. Overrides spec.logLevel;
	// defaults to info when neither is set.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`
	// Service configuration (type, port, annotations).
	// +optional
	Service *ComponentServiceSpec `json:"service,omitempty"`
	// Gunicorn worker configuration. Controls worker processes, threads, and related parameters.
	// +optional
	Gunicorn *GunicornSpec `json:"gunicorn,omitempty"`
	// Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely).
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`
}

// CeleryWorkerComponentSpec defines the celery worker component on the parent CRD.
type CeleryWorkerComponentSpec struct {
	ScalableComponentSpec `json:",inline"`
	ComponentSpec         `json:",inline"`
	// Per-component raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`
	// Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an
	// empty string to disable inherited bootstrap for this component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`
	// Superset app log level for this component. Overrides spec.logLevel;
	// defaults to info when neither is set.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`
	// Celery worker execution configuration. Controls concurrency, pool type, and related parameters.
	// +optional
	Celery *CeleryWorkerProcessSpec `json:"celery,omitempty"`
	// Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely).
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`
}

// CeleryBeatComponentSpec defines the celery beat component on the parent CRD.
// CeleryBeat is a singleton: it always runs with one replica, and the
// inherited `spec.replicas` value (if any) is ignored. The spec exposes no
// replicas field, no autoscaling, and no PodDisruptionBudget by design.
type CeleryBeatComponentSpec struct {
	// Deployment-level overrides (strategy, revision history). Replica count
	// is fixed at 1 by the controller and cannot be overridden.
	// +optional
	DeploymentTemplate *DeploymentTemplate `json:"deploymentTemplate,omitempty"`
	// Pod and container template for Celery beat pods.
	// +optional
	PodTemplate   *PodTemplate `json:"podTemplate,omitempty"`
	ComponentSpec `json:",inline"`
	// Per-component raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`
	// Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an
	// empty string to disable inherited bootstrap for this component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`
	// Superset app log level for this component. Overrides spec.logLevel;
	// defaults to info when neither is set.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`
	// Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely).
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`
}

// CeleryFlowerComponentSpec defines the celery flower component on the parent CRD.
type CeleryFlowerComponentSpec struct {
	ScalableComponentSpec `json:",inline"`
	ComponentSpec         `json:",inline"`
	// Per-component raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`
	// Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an
	// empty string to disable inherited bootstrap for this component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`
	// Superset app log level for this component. Overrides spec.logLevel;
	// defaults to info when neither is set.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`
	// Service configuration (type, port, annotations).
	// +optional
	Service *ComponentServiceSpec `json:"service,omitempty"`
}

// WebsocketServerComponentSpec defines the websocket server component on the parent CRD.
// The websocket server is a Node.js app — the default Superset image does not contain
// websocket_server.js, so an image override is required.
//
// Experimental: this component is not yet well supported. It requires a custom
// Node.js image, and path-based gateway/ingress routing to it has not been
// validated. The shape and behavior may change in a future release.
// +kubebuilder:validation:XValidation:rule="has(self.image) && has(self.image.repository) && size(self.image.repository) > 0",message="websocketServer.image.repository is required: the default Superset image does not include websocket_server.js"
// +kubebuilder:validation:XValidation:rule="!(has(self.config) && has(self.configFrom))",message="websocketServer.config and websocketServer.configFrom are mutually exclusive"
type WebsocketServerComponentSpec struct {
	ScalableComponentSpec `json:",inline"`
	ComponentSpec         `json:",inline"`
	// Inline config.json content for the websocket server. Only allowed in
	// Development mode because this config commonly contains jwtSecret or Redis
	// credentials. In Production, use configFrom to mount an existing Secret key.
	// +optional
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	Config *apiextensionsv1.JSON `json:"config,omitempty"`
	// Reference to a Secret key containing websocket server config.json.
	// The operator mounts the selected key at /home/superset-websocket/config.json
	// without reading or copying the Secret.
	// +optional
	ConfigFrom *corev1.SecretKeySelector `json:"configFrom,omitempty"`
	// Service configuration (type, port, annotations).
	// +optional
	Service *ComponentServiceSpec `json:"service,omitempty"`
}

// McpServerComponentSpec defines the MCP server component on the parent CRD.
type McpServerComponentSpec struct {
	ScalableComponentSpec `json:",inline"`
	ComponentSpec         `json:",inline"`
	// Per-component raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`
	// Per-component bootstrap script. Overrides spec.bootstrapScript. Set to an
	// empty string to disable inherited bootstrap for this component.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`
	// Superset app log level for this component. Overrides spec.logLevel;
	// defaults to info when neither is set.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`
	// Service configuration (type, port, annotations).
	// +optional
	Service *ComponentServiceSpec `json:"service,omitempty"`
	// Per-component SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely).
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`
}

// --- Lifecycle spec ---

// BaseTaskSpec contains fields shared by all lifecycle task types.
type BaseTaskSpec struct {
	// Command override for the task Job.
	// +optional
	// +listType=atomic
	Command []string `json:"command,omitempty"`

	// Trigger is an opaque string. Changing its value forces a re-run of this
	// task and all downstream tasks. Use a timestamp, UUID, or CI build ID.
	// +optional
	Trigger *string `json:"trigger,omitempty"`

	// RequiresDrain controls whether components must be drained before this
	// task runs. When true, the operator removes component workloads before
	// executing the task Job, preventing database connection conflicts. Drain is
	// skipped when the task is already complete for the current checksum, or when
	// no configured component has desired replicas greater than zero.
	// Defaults vary per task type: true for seed, backup, migrate, and rotate; false for init.
	// +optional
	RequiresDrain *bool `json:"requiresDrain,omitempty"`

	// Maximum timeout per attempt. Defaults to 5m (1h for backup).
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Maximum number of retries before permanent failure.
	// +optional
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	MaxRetries *int32 `json:"maxRetries,omitempty"`

	// Disabled skips this task entirely when true.
	// +optional
	Disabled *bool `json:"disabled,omitempty"`
}

// SchedulableBaseTaskSpec extends BaseTaskSpec with cron-based scheduling.
// Tasks that embed this type can be periodically re-executed without external
// triggers. The schedule is additive to the manual trigger field.
type SchedulableBaseTaskSpec struct {
	BaseTaskSpec `json:",inline"`

	// CronSchedule is a cron expression that triggers periodic re-execution of
	// this task and all downstream tasks. When the clock crosses a cron
	// boundary, the task checksum changes and the lifecycle pipeline re-runs.
	//
	// Uses standard cron syntax with 5 to 7 whitespace-separated fields: the
	// 5-field form is "minute hour day-of-month month day-of-week"; an optional
	// leading seconds field and/or trailing year field extend it to 6 or 7
	// fields. Examples: "0 2 * * *" (daily 2 AM UTC), "0 */6 * * *" (every 6
	// hours), "30 1 * * 1" (Mondays 1:30 AM UTC), "*/30 * * * * *" (every 30
	// seconds).
	// Predefined schedules (e.g. "@daily") are not accepted; use an explicit
	// field form. Pattern validation rejects only malformed *shape* at
	// admission (e.g. fewer than five or more than seven fields, disallowed
	// characters); out-of-range values like "99 99 99 99 99" still pass
	// admission and are caught by the runtime parser, which blocks the
	// lifecycle pipeline with an InvalidCronSchedule condition until the
	// expression is corrected.
	// +optional
	// +kubebuilder:validation:MinLength=9
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9*/,?-]+(\s+[A-Za-z0-9*/,?-]+){4,6}$`
	CronSchedule *string `json:"cronSchedule,omitempty"`
}

// UpgradeMode controls whether lifecycle upgrades require manual approval.
// +kubebuilder:validation:Enum=Automatic;Supervised
type UpgradeMode string

const (
	// UpgradeModeAutomatic runs lifecycle tasks immediately on image change.
	UpgradeModeAutomatic UpgradeMode = "Automatic"
	// UpgradeModeSupervised waits for an approval annotation before running lifecycle tasks.
	UpgradeModeSupervised UpgradeMode = "Supervised"
)

// LifecycleSpec defines lifecycle management configuration for database migrations
// and application initialization tasks.
// +kubebuilder:validation:XValidation:rule="!has(self.init) || !has(self.init.command) || size(self.init.command) == 0 || (!has(self.init.adminUser) && !has(self.init.loadExamples))",message="init.command is mutually exclusive with init.adminUser and init.loadExamples"
type LifecycleSpec struct {
	// UpgradeMode controls whether upgrades require manual approval.
	// Automatic runs immediately on image change; Supervised waits for an
	// approval annotation matching the recorded upgrade token before proceeding.
	// +optional
	// +kubebuilder:default=Automatic
	UpgradeMode *UpgradeMode `json:"upgradeMode,omitempty"`

	// Set to true to skip all lifecycle tasks entirely.
	// +optional
	Disabled *bool `json:"disabled,omitempty"`

	// Image override for lifecycle task Jobs.
	// +optional
	Image *ImageOverrideSpec `json:"image,omitempty"`

	// Pod and container template for lifecycle task Jobs.
	// +optional
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`

	// Retention policy for completed lifecycle task Jobs and their Pods.
	// +optional
	PodRetention *PodRetentionSpec `json:"podRetention,omitempty"`

	// Per-lifecycle raw Python appended after top-level config.
	// +optional
	Config *string `json:"config,omitempty"`

	// Bootstrap script for lifecycle migrate, rotate, and init task Jobs.
	// Overrides spec.bootstrapScript. Set to an empty string to disable inherited
	// bootstrap for lifecycle tasks.
	// +optional
	BootstrapScript *string `json:"bootstrapScript,omitempty"`

	// Per-lifecycle SQLAlchemy engine options (overrides spec.sqlaEngineOptions entirely).
	// +optional
	SQLAlchemyEngineOptions *SQLAlchemyEngineOptionsSpec `json:"sqlaEngineOptions,omitempty"`

	// Log level for all lifecycle tasks. Overrides spec.logLevel. A changed
	// level applies on each task's next run; it does not re-run tasks.
	// +optional
	LogLevel *LogLevel `json:"logLevel,omitempty"`

	// MaintenancePage configures a lightweight maintenance page served during
	// lifecycle drain and task execution. Presence enables the feature when a
	// drain will actually run and an existing web-server workload is present.
	// In managed mode (no image override), an nginx:alpine container serves
	// a default or custom HTML page. In custom mode (image set), the user's
	// image handles serving, and content fields are passed as env vars.
	// +optional
	MaintenancePage *MaintenancePageSpec `json:"maintenancePage,omitempty"`

	// Seed configures database seeding from an external source before running
	// migrations. The seed target is always spec.metastore. Only allowed in
	// Development or Staging mode.
	// +optional
	Seed *SeedTaskSpec `json:"seed,omitempty"`

	// Backup snapshots the metastore before a data-mutating task (migrate or
	// rotate) runs, so a failed or unwanted upgrade can be reverted by
	// restoring the snapshot. Presence enables the task. It runs at most once
	// per lifecycle run, before the first pending migrate or rotate task;
	// config-only changes that re-run only init never trigger it. By default
	// it runs after drain, so the snapshot matches the database that migrate
	// sees; a failed backup blocks the upgrade and leaves components drained.
	// +optional
	Backup *BackupTaskSpec `json:"backup,omitempty"`

	// Database migration task configuration.
	// +optional
	Migrate *MigrateTaskSpec `json:"migrate,omitempty"`

	// Secret key rotation task configuration. Runs after migrate and before init.
	// Presence enables the task; absence disables it.
	// +optional
	Rotate *RotateTaskSpec `json:"rotate,omitempty"`

	// Application initialization task configuration.
	// +optional
	Init *InitTaskSpec `json:"init,omitempty"`
}

// MigrateTaskSpec defines the database migration task.
// Triggers on image tag changes and upstream task re-execution.
type MigrateTaskSpec struct {
	BaseTaskSpec `json:",inline"`
}

// RotateTaskSpec defines the secret key rotation task.
// Runs superset re-encrypt-secrets between migrate and init when the
// secret key is rotated. Requires previousSecretKey or previousSecretKeyFrom
// to be set on the parent spec.
type RotateTaskSpec struct {
	BaseTaskSpec `json:",inline"`
}

// BackupTaskSpec defines the pre-upgrade metastore backup task.
// The default command dumps the metastore with pg_dump (custom format) or
// mysqldump into destination.persistentVolumeClaim, mounted at /backup. Each
// run writes a new timestamped dump plus a JSON manifest (image tags, Alembic
// revision, size, SHA-256); a dump is only committed after it has been read
// back in full and its checksum re-verified, and completed backups are never
// overwritten. Completed backups are only deleted when retention.keepLast is
// set. requiresDrain defaults to true: components are drained before the
// dump, so no writes land between the snapshot and migrate. Set it to false
// to take the dump while the current version keeps serving, which shortens
// downtime but can miss writes made after the dump. timeout defaults to 1h.
// +kubebuilder:validation:XValidation:rule="(has(self.disabled) && self.disabled) || (has(self.command) && size(self.command) > 0) || has(self.destination)",message="lifecycle.backup requires destination (or a custom command that ships the dump elsewhere); without it the dump would be written to the ephemeral container filesystem and lost"
// +kubebuilder:validation:XValidation:rule="!has(self.retention) || has(self.destination)",message="lifecycle.backup.retention requires destination; retention prunes dumps on the backup volume"
type BackupTaskSpec struct {
	BaseTaskSpec `json:",inline"`

	// Destination for backup files written by the default command.
	// +optional
	Destination *BackupDestinationSpec `json:"destination,omitempty"`

	// Retention prunes older backups of this Superset from the destination
	// after a new backup is committed. When unset, completed backups are
	// never deleted.
	// +optional
	Retention *BackupRetentionSpec `json:"retention,omitempty"`

	// Image for the backup Job. Defaults to postgres:17-alpine (PostgreSQL)
	// or mysql:8.4 (MySQL) based on metastore.type. The pg_dump client
	// major version must be greater than or equal to the server's. Partial
	// specs (e.g., only `tag` set) inherit the type-appropriate default for
	// omitted fields.
	// +optional
	Image *ContainerImageSpec `json:"image,omitempty"`

	// Pod and container template for the backup task Job.
	// +optional
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`

	// Retention policy for completed backup Jobs and their Pods.
	// +optional
	PodRetention *PodRetentionSpec `json:"podRetention,omitempty"`
}

// BackupDestinationSpec defines where backup files are written.
type BackupDestinationSpec struct {
	// PersistentVolumeClaim to write backup files to. The claim must already
	// exist in the Superset namespace; the operator only references it.
	// +kubebuilder:validation:Required
	PersistentVolumeClaim *BackupPVCSource `json:"persistentVolumeClaim"`
}

// BackupPVCSource references an existing PersistentVolumeClaim.
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || (!self.subPath.startsWith('/') && !self.subPath.matches('(^|/)[.][.](/|$)'))",message="subPath must be a relative path without '..' segments"
type BackupPVCSource struct {
	// Name of the PersistentVolumeClaim.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName"`

	// Sub-path within the volume to write backup files to.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	SubPath *string `json:"subPath,omitempty"`
}

// BackupRetentionSpec bounds how many backups are kept on the destination.
type BackupRetentionSpec struct {
	// KeepLast keeps the N most recent committed backups of this Superset
	// (matched by UID through their manifests) and deletes older ones after a
	// new backup has been committed and verified. Files without a manifest,
	// and backups written by other Superset resources sharing the volume, are
	// never deleted.
	// +kubebuilder:validation:Minimum=1
	KeepLast int32 `json:"keepLast"`
}

// InitTaskSpec defines the application initialization task.
// Triggers on config changes and upstream task re-execution.
type InitTaskSpec struct {
	BaseTaskSpec `json:",inline"`

	// Admin user to create during initialization. Only allowed in Development mode.
	// When set, the operator appends a superset fab create-admin step to the init command.
	// +optional
	AdminUser *AdminUserSpec `json:"adminUser,omitempty"`

	// Load example dashboards and data during initialization. Only allowed in Development mode.
	// When true, the operator appends a superset load-examples step to the init command.
	// +optional
	LoadExamples *bool `json:"loadExamples,omitempty"`
}

// AdminUserSpec defines admin user credentials for dev-mode initialization.
type AdminUserSpec struct {
	// Admin username.
	// +optional
	// +kubebuilder:default="admin"
	Username *string `json:"username,omitempty"`
	// Admin password. Stored as plain-text env var in Development mode.
	// +optional
	// +kubebuilder:default="admin"
	Password *string `json:"password,omitempty"`
	// Admin first name.
	// +optional
	// +kubebuilder:default="Superset"
	FirstName *string `json:"firstName,omitempty"`
	// Admin last name.
	// +optional
	// +kubebuilder:default="Admin"
	LastName *string `json:"lastName,omitempty"`
	// Admin email.
	// +optional
	// +kubebuilder:default="admin@example.com"
	Email *string `json:"email,omitempty"`
}

// PodRetentionPolicy selects which lifecycle task Jobs and Pods are kept after completion.
// +kubebuilder:validation:Enum=Delete;Retain;RetainOnFailure
type PodRetentionPolicy string

const (
	// PodRetentionPolicyDelete removes Jobs and Pods after completion.
	PodRetentionPolicyDelete PodRetentionPolicy = "Delete"
	// PodRetentionPolicyRetain keeps all Jobs and Pods.
	PodRetentionPolicyRetain PodRetentionPolicy = "Retain"
	// PodRetentionPolicyRetainOnFailure keeps only failed Jobs and Pods.
	PodRetentionPolicyRetainOnFailure PodRetentionPolicy = "RetainOnFailure"
)

// PodRetentionSpec defines retention behavior for lifecycle task Jobs and their Pods.
type PodRetentionSpec struct {
	// Retention policy: Delete removes Jobs and Pods after completion, Retain keeps all,
	// RetainOnFailure (the default) keeps only failed Jobs and Pods for debugging and
	// deletes successful ones to reduce noise. Retained Jobs and Pods are automatically
	// deleted when the task is reset or disabled, and garbage-collected when the
	// parent Superset CR is deleted.
	// +optional
	// +kubebuilder:default=RetainOnFailure
	Policy *PodRetentionPolicy `json:"policy,omitempty"`
}

// MaintenancePageSpec configures a lightweight maintenance page served while
// components are drained for lifecycle tasks. The page is only started when a
// drain will actually run and an existing web-server workload is present.
// Supports two modes:
//   - Managed (default): uses nginx:alpine with operator-generated HTML and nginx config.
//   - Custom (image set): user provides their own image/command; content fields
//     are passed as SUPERSET_OPERATOR__MAINTENANCE_* env vars.
type MaintenancePageSpec struct {
	// Title displayed on the maintenance page heading (managed mode).
	// In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_TITLE.
	// +optional
	Title *string `json:"title,omitempty"`

	// Message displayed below the title (managed mode).
	// In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_MESSAGE.
	// +optional
	Message *string `json:"message,omitempty"`

	// Full HTML page content. When set in managed mode, title and message are
	// ignored and this value is served as the complete page.
	// In custom mode, passed as env var SUPERSET_OPERATOR__MAINTENANCE_BODY.
	// +optional
	Body *string `json:"body,omitempty"`

	// Image for the maintenance page container. When set, switches to custom
	// mode: no nginx config is injected, and the user's image is responsible
	// for serving HTTP traffic on the web-server port (default 8088). The port
	// must match the web-server Service's target port since the maintenance page
	// takes over that Service during lifecycle tasks.
	// When unset, defaults to nginx:alpine (managed mode). Partial specs (e.g.,
	// only `tag` set) inherit the nginx default for the omitted fields.
	// +optional
	Image *ContainerImageSpec `json:"image,omitempty"`

	// Number of maintenance page pod replicas.
	// +optional
	// +kubebuilder:default=1
	Replicas *int32 `json:"replicas,omitempty"`

	// Deployment-level overrides for the maintenance page (strategy, revision history).
	// For pod-level settings, use PodTemplate.
	// +optional
	DeploymentTemplate *DeploymentTemplate `json:"deploymentTemplate,omitempty"`

	// Pod template for the maintenance page pod.
	// +optional
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`
}

// --- Seed spec ---

// SeedTaskSpec configures database seeding from an external source into
// this CR's metastore. Runs before migrate and init tasks. The seed target
// is always spec.metastore — the metastore user must have CREATEDB rights.
// Only allowed in Development or Staging mode.
// Triggers on source config changes and the trigger field (inherited from BaseTaskSpec).
type SeedTaskSpec struct {
	SchedulableBaseTaskSpec `json:",inline"`

	// Source database to seed from (typically production, read-only user).
	Source SeedSourceSpec `json:"source"`

	// Tables to exclude entirely from the dump (schema and data).
	// +optional
	ExcludeTables []string `json:"excludeTables,omitempty"`

	// Tables where schema is dumped but data is not. Useful for large tables
	// needed by migrations but not for testing (e.g., "logs", "query").
	// +optional
	ExcludeTableData []string `json:"excludeTableData,omitempty"`

	// SQL statements to execute against the target database after seeding.
	// Useful for sanitizing seeded data (e.g., disabling alerts, deleting
	// OAuth tokens, masking PII).
	// +optional
	PostSeedSQL []string `json:"postSeedSQL,omitempty"`

	// Image for the seed Job. Defaults to postgres:17-alpine (PostgreSQL)
	// or mysql:8.4 (MySQL) based on metastore.type. Partial specs (e.g.,
	// only `tag` set) inherit the type-appropriate default for omitted fields.
	// +optional
	Image *ContainerImageSpec `json:"image,omitempty"`

	// Pod and container template for the seed task Job.
	// +optional
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`

	// Retention policy for completed seed Jobs and their Pods.
	// +optional
	PodRetention *PodRetentionSpec `json:"podRetention,omitempty"`
}

// SeedSourceSpec defines the source database connection for seeding. The
// source uses the same database type as the target (metastore.type).
// +kubebuilder:validation:XValidation:rule="has(self.host) != has(self.hostFrom)",message="exactly one of host or hostFrom must be set"
// +kubebuilder:validation:XValidation:rule="!(has(self.port) && has(self.portFrom))",message="port and portFrom are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="has(self.database) != has(self.databaseFrom)",message="exactly one of database or databaseFrom must be set"
// +kubebuilder:validation:XValidation:rule="has(self.username) != has(self.usernameFrom)",message="exactly one of username or usernameFrom must be set"
// +kubebuilder:validation:XValidation:rule="has(self.password) || has(self.passwordFrom)",message="one of password or passwordFrom must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.password) || !has(self.passwordFrom)",message="password and passwordFrom are mutually exclusive"
type SeedSourceSpec struct {
	// Source database hostname.
	// Mutually exclusive with hostFrom.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Host string `json:"host,omitempty"`

	// Reference to a Secret key containing the source database hostname.
	// Mutually exclusive with host.
	// +optional
	HostFrom *corev1.SecretKeySelector `json:"hostFrom,omitempty"`

	// Source database port. Defaults to 5432 (PostgreSQL) or 3306 (MySQL) based on metastore.type.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port *int32 `json:"port,omitempty"`

	// Reference to a Secret key containing the source database port as a decimal string.
	// Mutually exclusive with port.
	// +optional
	PortFrom *corev1.SecretKeySelector `json:"portFrom,omitempty"`

	// Database name on the source server.
	// Mutually exclusive with databaseFrom.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Database string `json:"database,omitempty"`

	// Reference to a Secret key containing the source database name.
	// Mutually exclusive with database.
	// +optional
	DatabaseFrom *corev1.SecretKeySelector `json:"databaseFrom,omitempty"`

	// Username for the source database (should have read-only access).
	// Mutually exclusive with usernameFrom.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Username string `json:"username,omitempty"`

	// Reference to a Secret key containing the source database username.
	// Mutually exclusive with username.
	// +optional
	UsernameFrom *corev1.SecretKeySelector `json:"usernameFrom,omitempty"`

	// Password for the source database (Development mode only). In Staging,
	// use passwordFrom to reference a Kubernetes Secret.
	// +optional
	Password *string `json:"password,omitempty"`

	// PasswordFrom references a Secret containing the source database password.
	// +optional
	PasswordFrom *corev1.SecretKeySelector `json:"passwordFrom,omitempty"`
}

// --- Networking spec ---

// NetworkingSpec defines external access configuration.
// +kubebuilder:validation:XValidation:rule="!(has(self.gateway) && has(self.ingress))",message="gateway and ingress are mutually exclusive"
type NetworkingSpec struct {
	// Gateway API HTTPRoute configuration.
	// +optional
	Gateway *GatewaySpec `json:"gateway,omitempty"`

	// Ingress configuration.
	// +optional
	Ingress *IngressSpec `json:"ingress,omitempty"`
}

// GatewaySpec defines HTTPRoute configuration.
type GatewaySpec struct {
	// Reference to the Gateway resource to attach the HTTPRoute to.
	GatewayRef gatewayv1.ParentReference `json:"gatewayRef"`
	// Hostnames for the HTTPRoute (e.g., "superset.example.com").
	// +optional
	Hostnames []gatewayv1.Hostname `json:"hostnames,omitempty"`
	// HTTPRoute annotations.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// HTTPRoute labels.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
}

// IngressSpec defines Ingress configuration.
type IngressSpec struct {
	// IngressClass name (e.g., "nginx") that determines which controller processes this Ingress.
	// +optional
	ClassName *string `json:"className,omitempty"`
	// Primary hostname for the Ingress rule (e.g., "superset.example.com").
	// +optional
	Host string `json:"host,omitempty"`
	// Ingress annotations (e.g., for TLS, auth, or controller-specific configuration).
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// Ingress labels.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// Additional host/path rules beyond the primary host.
	// +optional
	Hosts []IngressHost `json:"hosts,omitempty"`
	// TLS configuration (certificate secrets and hostnames).
	// +optional
	TLS []networkingv1.IngressTLS `json:"tls,omitempty"`
}

// IngressHost defines a host rule for the Ingress.
type IngressHost struct {
	// Hostname matched by this rule. Empty matches all hosts.
	// +optional
	Host string `json:"host,omitempty"`
	// Paths routed to the web server for this host. When empty, the host gets
	// the default per-component routes.
	// +optional
	Paths []IngressPath `json:"paths,omitempty"`
}

// IngressPath defines a path rule for an Ingress host.
type IngressPath struct {
	// URL path matched by this rule.
	// +kubebuilder:default="/"
	Path string `json:"path,omitempty"`
	// How the path is matched (Prefix, Exact, or ImplementationSpecific).
	// +optional
	// +kubebuilder:default="Prefix"
	PathType *networkingv1.PathType `json:"pathType,omitempty"`
}

// --- Monitoring and NetworkPolicy ---

// MonitoringSpec defines Prometheus monitoring configuration.
type MonitoringSpec struct {
	// Prometheus ServiceMonitor for the web server. Requires the prometheus-operator CRDs.
	// +optional
	ServiceMonitor *ServiceMonitorSpec `json:"serviceMonitor,omitempty"`
}

// ServiceMonitorSpec defines the ServiceMonitor configuration.
type ServiceMonitorSpec struct {
	// Scrape interval (e.g., "30s"). How often Prometheus scrapes the web server metrics endpoint.
	// +optional
	// +kubebuilder:default="30s"
	Interval *string `json:"interval,omitempty"`
	// Labels for Prometheus ServiceMonitor discovery (must match your Prometheus selector).
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// Maximum time to wait for a scrape response before timing out.
	// +optional
	ScrapeTimeout *string `json:"scrapeTimeout,omitempty"`
}

// NetworkPolicySpec defines network segmentation configuration.
type NetworkPolicySpec struct {
	// Additional ingress rules appended to the operator-generated NetworkPolicy (e.g., allow traffic from monitoring namespace).
	// +optional
	ExtraIngress []networkingv1.NetworkPolicyIngressRule `json:"extraIngress,omitempty"`
	// Additional egress rules appended to the operator-generated NetworkPolicy.
	// +optional
	ExtraEgress []networkingv1.NetworkPolicyEgressRule `json:"extraEgress,omitempty"`
}

// --- ServiceAccount ---

// ServiceAccountSpec defines ServiceAccount configuration.
// +kubebuilder:validation:XValidation:rule="!has(self.create) || self.create == true || (has(self.name) && size(self.name) > 0)",message="serviceAccount.name is required when serviceAccount.create is false (otherwise pods would silently use the default ServiceAccount of the namespace)"
type ServiceAccountSpec struct {
	// When true (default), the operator creates a ServiceAccount. When false, it references an existing one.
	// +optional
	Create *bool `json:"create,omitempty"`
	// ServiceAccount name. Created by the operator when create=true; must pre-exist when create=false.
	// +optional
	Name string `json:"name,omitempty"`
	// ServiceAccount annotations (e.g., for IAM role bindings on cloud platforms).
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// --- Parent status ---

// SupersetPhase is the high-level phase of a Superset instance.
// +kubebuilder:validation:Enum=Initializing;Upgrading;Running;Degraded;Suspended;Blocked;AwaitingApproval
type SupersetPhase string

const (
	// SupersetPhaseInitializing means lifecycle tasks are running for a new instance.
	SupersetPhaseInitializing SupersetPhase = "Initializing"
	// SupersetPhaseUpgrading means lifecycle tasks are running for an image change.
	SupersetPhaseUpgrading SupersetPhase = "Upgrading"
	// SupersetPhaseRunning means all enabled components are ready.
	SupersetPhaseRunning SupersetPhase = "Running"
	// SupersetPhaseDegraded means one or more components are not ready.
	SupersetPhaseDegraded SupersetPhase = "Degraded"
	// SupersetPhaseSuspended means reconciliation is suspended.
	SupersetPhaseSuspended SupersetPhase = "Suspended"
	// SupersetPhaseBlocked means a lifecycle task failed and blocks progress.
	SupersetPhaseBlocked SupersetPhase = "Blocked"
	// SupersetPhaseAwaitingApproval means a supervised upgrade is waiting for approval.
	SupersetPhaseAwaitingApproval SupersetPhase = "AwaitingApproval"
)

// SupersetStatus defines the observed state of Superset.
type SupersetStatus struct {
	// Standard Kubernetes conditions describing the Superset's state.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Most recent metadata.generation the operator has reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Ready summarizes ready component replicas across all enabled components
	// in "ready/desired" format.
	// +optional
	Ready string `json:"ready,omitempty"`
	// Per-component workload status.
	// +optional
	Components *ComponentStatusMap `json:"components,omitempty"`
	// Lifecycle tracks the current lifecycle state.
	// +optional
	Lifecycle *LifecycleStatus `json:"lifecycle,omitempty"`
	// Last image (repository:tag) that successfully completed the lifecycle.
	// Used to detect image changes on subsequent reconciles.
	// +optional
	LastLifecycleImage string `json:"lastLifecycleImage,omitempty"`
	// Tag is the resolved image tag currently reconciled.
	// +optional
	Tag string `json:"tag,omitempty"`
	// Checksum of the shared configuration inputs (secret key, metastore, Valkey,
	// config, and worker presets) last reconciled.
	// +optional
	ConfigChecksum string `json:"configChecksum,omitempty"`
	// High-level phase.
	// +optional
	Phase SupersetPhase `json:"phase,omitempty"`
}

// LifecyclePhase is the current step of the lifecycle pipeline.
// +kubebuilder:validation:Enum=Seeding;Draining;BackingUp;Migrating;Rotating;Initializing;Restoring;Complete;Blocked;AwaitingApproval
type LifecyclePhase string

const (
	// LifecyclePhaseSeeding means the seed task is running.
	LifecyclePhaseSeeding LifecyclePhase = "Seeding"
	// LifecyclePhaseDraining means components are being scaled down before lifecycle tasks.
	LifecyclePhaseDraining LifecyclePhase = "Draining"
	// LifecyclePhaseBackingUp means the pre-upgrade backup task is running.
	LifecyclePhaseBackingUp LifecyclePhase = "BackingUp"
	// LifecyclePhaseMigrating means the migrate task is running.
	LifecyclePhaseMigrating LifecyclePhase = "Migrating"
	// LifecyclePhaseRotating means the rotate task is running.
	LifecyclePhaseRotating LifecyclePhase = "Rotating"
	// LifecyclePhaseInitializing means the init task is running.
	LifecyclePhaseInitializing LifecyclePhase = "Initializing"
	// LifecyclePhaseRestoring means lifecycle tasks finished and components are being brought back up.
	LifecyclePhaseRestoring LifecyclePhase = "Restoring"
	// LifecyclePhaseComplete means all enabled lifecycle tasks have completed.
	LifecyclePhaseComplete LifecyclePhase = "Complete"
	// LifecyclePhaseBlocked means a lifecycle task failed and blocks progress.
	LifecyclePhaseBlocked LifecyclePhase = "Blocked"
	// LifecyclePhaseAwaitingApproval means a supervised upgrade is waiting for approval.
	LifecyclePhaseAwaitingApproval LifecyclePhase = "AwaitingApproval"
)

// LifecycleStatus tracks the current lifecycle task execution state.
type LifecycleStatus struct {
	// Phase of the lifecycle: Seeding, Draining, BackingUp, Migrating, Rotating, Initializing, Restoring, Complete, Blocked, AwaitingApproval.
	// +optional
	Phase LifecyclePhase `json:"phase,omitempty"`
	// MaintenanceActive indicates the maintenance page is currently serving traffic
	// via the web-server Service.
	// +optional
	MaintenanceActive bool `json:"maintenanceActive,omitempty"`
	// LastCompletedChecksums maps task type to its task checksum at last
	// successful completion. Used to detect input drift when task status refs
	// are absent.
	// +optional
	LastCompletedChecksums map[string]string `json:"lastCompletedChecksums,omitempty"`
	// Seed task status summary.
	// +optional
	Seed *TaskRefStatus `json:"seed,omitempty"`
	// Backup task status summary.
	// +optional
	Backup *TaskRefStatus `json:"backup,omitempty"`
	// SettledChecksum is a hash of LastCompletedChecksums recorded when the
	// lifecycle pipeline last fully completed. It stays fixed while a run is in
	// progress, which is what limits the backup task to one snapshot per run.
	// +optional
	SettledChecksum string `json:"settledChecksum,omitempty"`
	// Backups lists the most recent verified backups written by the default
	// backup command, newest first (at most 5). It is a convenience view of the
	// backup Job results; the manifest stored next to each dump on the backup
	// volume is the source of truth, and entries are kept when backup is
	// disabled or removed.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=5
	Backups []BackupRecord `json:"backups,omitempty"`
	// Migrate task status summary.
	// +optional
	Migrate *TaskRefStatus `json:"migrate,omitempty"`
	// Rotate task status summary.
	// +optional
	Rotate *TaskRefStatus `json:"rotate,omitempty"`
	// Init task status summary.
	// +optional
	Init *TaskRefStatus `json:"init,omitempty"`
	// Upgrade context (populated during active upgrade).
	// +optional
	Upgrade *UpgradeContext `json:"upgrade,omitempty"`
}

// BackupRecord describes one committed, verified metastore backup.
type BackupRecord struct {
	// Location of the dump: pvc://{claimName}/{subPath}/{file}.
	Location string `json:"location"`
	// SizeBytes is the dump size in bytes.
	SizeBytes int64 `json:"sizeBytes"`
	// SHA256 is the hex SHA-256 digest of the dump, re-verified after commit.
	SHA256 string `json:"sha256"`
	// AlembicRevision is the metastore schema revision captured in the dump.
	// +optional
	AlembicRevision string `json:"alembicRevision,omitempty"`
	// FromImage is the lifecycle image the metastore was on when it was
	// dumped (empty before the first completed lifecycle run). Restore the
	// dump with this image.
	// +optional
	FromImage string `json:"fromImage,omitempty"`
	// ToImage is the lifecycle image the upgrade that triggered the backup
	// was moving to.
	// +optional
	ToImage string `json:"toImage,omitempty"`
	// CreatedAt is when the dump was committed.
	CreatedAt metav1.Time `json:"createdAt"`
}

// TaskState is the execution state of a lifecycle task.
// +kubebuilder:validation:Enum=Pending;Running;Complete;Failed
type TaskState string

const (
	// TaskStatePending means the task has not started yet.
	TaskStatePending TaskState = "Pending"
	// TaskStateRunning means the task Job is running.
	TaskStateRunning TaskState = "Running"
	// TaskStateComplete means the task Job succeeded.
	TaskStateComplete TaskState = "Complete"
	// TaskStateFailed means the task Job failed.
	TaskStateFailed TaskState = "Failed"
)

// TaskRefStatus holds the projected status summary of a lifecycle task.
type TaskRefStatus struct {
	// Current state of the task.
	// +optional
	State TaskState `json:"state,omitempty"`
	// When the current task run started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// When the task last reached a terminal state.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Number of attempts made for the current task inputs.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// Maximum number of attempts before the task is considered permanently failed.
	// +optional
	MaxRetries int32 `json:"maxRetries,omitempty"`
	// Image (repository:tag) of the task Job's main container.
	// +optional
	Image string `json:"image,omitempty"`
	// Human-readable detail about the task state. Failure messages are redacted and truncated.
	// +optional
	Message string `json:"message,omitempty"`
	// NextAttemptAt is the earliest time the operator may retry this task after
	// a failure or timeout.
	// +optional
	NextAttemptAt *metav1.Time `json:"nextAttemptAt,omitempty"`
	// DesiredChecksum is the checksum for the task inputs the operator is
	// currently trying to execute.
	// +optional
	DesiredChecksum string `json:"desiredChecksum,omitempty"`
	// CompletedChecksum is the task input checksum that last reached a terminal
	// Complete or Failed state.
	// +optional
	CompletedChecksum string `json:"completedChecksum,omitempty"`
	// Task-level conditions.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// LastScheduledAt is the cron tick that triggered the most recent scheduled run.
	// +optional
	LastScheduledAt *metav1.Time `json:"lastScheduledAt,omitempty"`
	// NextScheduleAt is the next future cron tick when the schedule will fire.
	// +optional
	NextScheduleAt *metav1.Time `json:"nextScheduleAt,omitempty"`
}

// UpgradeContext tracks the current upgrade operation.
type UpgradeContext struct {
	// FromTag is the image tag previously reconciled.
	// +optional
	FromTag string `json:"fromTag,omitempty"`
	// ToTag is the image tag being reconciled.
	// +optional
	ToTag string `json:"toTag,omitempty"`
	// ApprovalToken is the annotation value required to approve this exact upgrade transition.
	// +optional
	ApprovalToken string `json:"approvalToken,omitempty"`
	// When the operator first observed this upgrade.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
}

// ComponentStatusMap holds status for each component.
type ComponentStatusMap struct {
	// Web server status.
	// +optional
	WebServer *ComponentRefStatus `json:"webServer,omitempty"`
	// Celery worker status.
	// +optional
	CeleryWorker *ComponentRefStatus `json:"celeryWorker,omitempty"`
	// Celery beat status.
	// +optional
	CeleryBeat *ComponentRefStatus `json:"celeryBeat,omitempty"`
	// Celery Flower status.
	// +optional
	CeleryFlower *ComponentRefStatus `json:"celeryFlower,omitempty"`
	// Websocket server status.
	// +optional
	WebsocketServer *ComponentRefStatus `json:"websocketServer,omitempty"`
	// MCP server status.
	// +optional
	McpServer *ComponentRefStatus `json:"mcpServer,omitempty"`
}

// ComponentPhase summarizes the workload state of a component.
// +kubebuilder:validation:Enum=Pending;Progressing;Ready;Unavailable;Drained
type ComponentPhase string

const (
	// ComponentPhasePending means the component Deployment does not exist yet.
	ComponentPhasePending ComponentPhase = "Pending"
	// ComponentPhaseProgressing means the component Deployment is rolling out.
	ComponentPhaseProgressing ComponentPhase = "Progressing"
	// ComponentPhaseReady means all desired replicas are ready.
	ComponentPhaseReady ComponentPhase = "Ready"
	// ComponentPhaseUnavailable means the component has no ready replicas.
	ComponentPhaseUnavailable ComponentPhase = "Unavailable"
	// ComponentPhaseDrained means the component is scaled down while lifecycle tasks run.
	ComponentPhaseDrained ComponentPhase = "Drained"
)

// ComponentRefStatus holds the status summary of a managed component.
type ComponentRefStatus struct {
	// Phase summarizes the component workload state.
	// +optional
	Phase ComponentPhase `json:"phase,omitempty"`
	// Resources lists the Kubernetes resources currently expected for this
	// component and whether the operator can observe them.
	// +optional
	// +listType=map
	// +listMapKey=kind
	// +listMapKey=name
	Resources []ComponentResourceStatus `json:"resources,omitempty"`
	// Image currently configured on the component's main container.
	// +optional
	Image string `json:"image,omitempty"`
	// Desired replica count used for status reporting.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// ReadyReplicas is the number of ready component pods.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// UpdatedReplicas is the number of pods updated to the current template.
	// +optional
	UpdatedReplicas int32 `json:"updatedReplicas,omitempty"`
	// AvailableReplicas is the number of available component pods.
	// +optional
	AvailableReplicas int32 `json:"availableReplicas,omitempty"`
	// Checksum stamped on the component pod template by the parent. Drives
	// rolling restarts; surfaced here so users can see which revision each
	// component is reconciling against.
	// +optional
	ConfigChecksum string `json:"configChecksum,omitempty"`
	// Message gives a short human-oriented reason when the component is not ready.
	// +optional
	Message string `json:"message,omitempty"`
}

// ComponentResourceState reports whether an expected component resource exists.
// +kubebuilder:validation:Enum=Present;Missing
type ComponentResourceState string

const (
	// ComponentResourcePresent means the resource exists.
	ComponentResourcePresent ComponentResourceState = "Present"
	// ComponentResourceMissing means the resource does not exist.
	ComponentResourceMissing ComponentResourceState = "Missing"
)

// ComponentResourceStatus describes one Kubernetes resource managed for a
// component.
type ComponentResourceStatus struct {
	// Resource kind, for example Deployment, Service, ConfigMap, HorizontalPodAutoscaler.
	Kind string `json:"kind"`
	// Resource name.
	Name string `json:"name"`
	// Observed status: Present or Missing.
	Status ComponentResourceState `json:"status"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:shortName=sup
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Tag",type=string,JSONPath=`.status.tag`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Lifecycle",type=string,JSONPath=`.status.lifecycle.phase`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.ready`
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=="Available")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="metadata.name must be at most 63 characters (label values and Service names are limited to 63 characters)"
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$')",message="metadata.name must be a valid DNS label (lowercase alphanumeric and hyphens only, no dots or underscores); the operator derives Service names from CR names"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.webServer) || size(self.metadata.name) <= 52",message="metadata.name must be at most 52 characters when webServer is enabled (sub-resource suffix '-web-server' is 11 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.celeryWorker) || size(self.metadata.name) <= 49",message="metadata.name must be at most 49 characters when celeryWorker is enabled (sub-resource suffix '-celery-worker' is 14 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.celeryBeat) || size(self.metadata.name) <= 51",message="metadata.name must be at most 51 characters when celeryBeat is enabled (sub-resource suffix '-celery-beat' is 12 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.celeryFlower) || size(self.metadata.name) <= 49",message="metadata.name must be at most 49 characters when celeryFlower is enabled (sub-resource suffix '-celery-flower' is 14 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.websocketServer) || size(self.metadata.name) <= 46",message="metadata.name must be at most 46 characters when websocketServer is enabled (sub-resource suffix '-websocket-server' is 17 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.mcpServer) || size(self.metadata.name) <= 52",message="metadata.name must be at most 52 characters when mcpServer is enabled (sub-resource suffix '-mcp-server' is 11 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.lifecycle) || !has(self.spec.lifecycle.maintenancePage) || size(self.metadata.name) <= 46",message="metadata.name must be at most 46 characters when lifecycle.maintenancePage is enabled (sub-resource suffix '-maintenance-page' is 17 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.lifecycle) || !has(self.spec.lifecycle.rotate) || size(self.metadata.name) <= 49",message="metadata.name must be at most 49 characters when lifecycle.rotate is enabled (task name '{parent}-rotate' + ConfigMap suffix '-config' must fit within 63 chars)"
// +kubebuilder:validation:XValidation:rule="(has(self.spec.lifecycle) && has(self.spec.lifecycle.disabled) && self.spec.lifecycle.disabled == true) || size(self.metadata.name) <= 48",message="metadata.name must be at most 48 characters when lifecycle is enabled (task name '{parent}-migrate' + ConfigMap suffix '-config' must fit within 63 chars)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.serviceAccount) || (has(self.spec.serviceAccount.create) && self.spec.serviceAccount.create == false) || !has(self.spec.serviceAccount.name) || self.spec.serviceAccount.name == self.metadata.name",message="serviceAccount.name must equal metadata.name when the operator creates the ServiceAccount (serviceAccount.create is true or unset); set serviceAccount.create=false to reference a pre-existing ServiceAccount with a different name"
// +kubebuilder:validation:XValidation:rule="!((!has(oldSelf.spec.environment) || oldSelf.spec.environment == 'Production') && (has(self.spec.environment) && self.spec.environment != 'Production'))",message="environment cannot be changed from Production to Development or Staging in place (it would re-arm inline secrets and the destructive seed against production references); delete and recreate the Superset to change environment out of Production"

// Superset is the top-level resource representing a complete Superset deployment.
type Superset struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SupersetSpec   `json:"spec,omitempty"`
	Status            SupersetStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SupersetList contains a list of Superset.
type SupersetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Superset `json:"items"`
}
