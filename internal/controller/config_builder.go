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

package controller

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	naming "github.com/apache/superset-kubernetes-operator/internal/common"
	supersetconfig "github.com/apache/superset-kubernetes-operator/internal/config"
	"github.com/apache/superset-kubernetes-operator/internal/resolution"
)

func convertTopLevelSpec(spec *supersetv1alpha1.SupersetSpec) *resolution.SharedInput {
	return &resolution.SharedInput{
		Replicas:            spec.Replicas,
		DeploymentTemplate:  spec.DeploymentTemplate,
		PodTemplate:         spec.PodTemplate,
		Autoscaling:         spec.Autoscaling,
		PodDisruptionBudget: spec.PodDisruptionBudget,
		ScalingMode:         spec.ScalingMode,
	}
}

// buildInitCommand constructs the init shell command from InitTaskSpec fields.
func buildInitCommand(init *supersetv1alpha1.InitTaskSpec) []string {
	script := "superset init"

	if init != nil && init.AdminUser != nil {
		script += ` && (superset fab create-admin` +
			` --username "$SUPERSET_OPERATOR__ADMIN_USERNAME"` +
			` --password "$SUPERSET_OPERATOR__ADMIN_PASSWORD"` +
			` --firstname "$SUPERSET_OPERATOR__ADMIN_FIRST_NAME"` +
			` --lastname "$SUPERSET_OPERATOR__ADMIN_LAST_NAME"` +
			` --email "$SUPERSET_OPERATOR__ADMIN_EMAIL"` +
			` || true)`
	}

	if init != nil && init.LoadExamples != nil && *init.LoadExamples {
		script += " && superset load-examples"
	}

	return []string{bootstrapShell, "-c", script}
}

func convertTaskComponent(lifecycle *supersetv1alpha1.LifecycleSpec, command []string) *resolution.ComponentInput {
	var pt *supersetv1alpha1.PodTemplate
	if lifecycle != nil {
		pt = lifecycle.PodTemplate
	}

	var ct *supersetv1alpha1.ContainerTemplate
	if pt != nil && pt.Container != nil {
		copied := *pt.Container
		ct = &copied
	} else {
		ct = &supersetv1alpha1.ContainerTemplate{}
	}
	ct.Command = command

	if pt != nil {
		copied := *pt
		copied.Container = ct
		pt = &copied
	} else {
		pt = &supersetv1alpha1.PodTemplate{Container: ct}
	}

	return &resolution.ComponentInput{
		PodTemplate: pt,
	}
}

// collectLifecycleInitEnvVars returns env vars for the init task (admin user
// credentials). adminUser is Development-only, like inline secrets.
func collectLifecycleInitEnvVars(spec *supersetv1alpha1.SupersetSpec) []corev1.EnvVar {
	lifecycle := spec.Lifecycle
	if !isDevEnvironment(spec) || lifecycle == nil || lifecycle.Init == nil || lifecycle.Init.AdminUser == nil {
		return nil
	}
	admin := lifecycle.Init.AdminUser
	return []corev1.EnvVar{
		{Name: naming.EnvAdminUsername, Value: derefOrDefault(admin.Username, "admin")},
		{Name: naming.EnvAdminPassword, Value: derefOrDefault(admin.Password, "admin")},
		{Name: naming.EnvAdminFirstName, Value: derefOrDefault(admin.FirstName, "Superset")},
		{Name: naming.EnvAdminLastName, Value: derefOrDefault(admin.LastName, "Admin")},
		{Name: naming.EnvAdminEmail, Value: derefOrDefault(admin.Email, "admin@example.com")},
	}
}

// --- Config input building ---

func buildConfigInput(spec *supersetv1alpha1.SupersetSpec) *supersetconfig.ConfigInput {
	input := &supersetconfig.ConfigInput{}

	if spec.Metastore != nil {
		if spec.Metastore.URI != nil || spec.Metastore.URIFrom != nil {
			input.MetastoreMode = supersetconfig.MetastorePassthrough
		} else if isStructuredMetastore(spec.Metastore) {
			input.MetastoreMode = supersetconfig.MetastoreStructured
			dbType := supersetv1alpha1.DatabaseTypePostgreSQL
			if spec.Metastore.Type != nil {
				dbType = *spec.Metastore.Type
			}
			input.DBType = dbType
			if spec.Metastore.Driver != nil {
				input.DBDriver = *spec.Metastore.Driver
			}
		}
	}

	if spec.Valkey != nil {
		input.Valkey = buildValkeyInput(spec.Valkey)
	}

	input.FeatureFlags = spec.FeatureFlags

	if spec.Config != nil {
		input.Config = *spec.Config
	}

	input.HasPreviousSecretKey = spec.PreviousSecretKey != nil || spec.PreviousSecretKeyFrom != nil

	return input
}

// buildValkeyInput converts the CRD ValkeySpec into a resolved ValkeyInput with defaults applied.
func buildValkeyInput(v *supersetv1alpha1.ValkeySpec) *supersetconfig.ValkeyInput {
	vi := &supersetconfig.ValkeyInput{
		Cache:                   resolveValkeyCache(v.Cache, 1, "superset_", 300),
		DataCache:               resolveValkeyCache(v.DataCache, 2, "superset_data_", 86400),
		FilterStateCache:        resolveValkeyCache(v.FilterStateCache, 3, "superset_filter_", 3600),
		ExploreFormDataCache:    resolveValkeyCache(v.ExploreFormDataCache, 4, "superset_explore_", 3600),
		ThumbnailCache:          resolveValkeyCache(v.ThumbnailCache, 5, "superset_thumbnail_", 3600),
		DistributedCoordination: resolveValkeyCache(v.DistributedCoordination, 7, "coordination_", 300),
		CeleryBroker:            resolveValkeyCelery(v.CeleryBroker, 0),
		CeleryResultBackend:     resolveValkeyCelery(v.CeleryResultBackend, 0),
		ResultsBackend:          resolveValkeyResults(v.ResultsBackend, 6, "superset_results_"),
	}

	if v.SSL != nil {
		vi.SSL = true
		if v.SSL.CertRequired != nil {
			vi.SSLCertRequired = *v.SSL.CertRequired
		}
		if v.SSL.KeyFile != nil {
			vi.SSLKeyFile = *v.SSL.KeyFile
		}
		if v.SSL.CertFile != nil {
			vi.SSLCertFile = *v.SSL.CertFile
		}
		if v.SSL.CACertFile != nil {
			vi.SSLCACertFile = *v.SSL.CACertFile
		}
	}

	return vi
}

func resolveValkeyCache(spec *supersetv1alpha1.ValkeyCacheSpec, defaultDB int32, defaultPrefix string, defaultTimeout int32) supersetconfig.ValkeyCacheInput {
	input := supersetconfig.ValkeyCacheInput{
		Database:       defaultDB,
		KeyPrefix:      defaultPrefix,
		DefaultTimeout: defaultTimeout,
	}
	if spec == nil {
		return input
	}
	if spec.Disabled != nil && *spec.Disabled {
		input.Disabled = true
	}
	if spec.Database != nil {
		input.Database = *spec.Database
	}
	if spec.KeyPrefix != nil {
		input.KeyPrefix = *spec.KeyPrefix
	}
	if spec.DefaultTimeout != nil {
		input.DefaultTimeout = *spec.DefaultTimeout
	}
	return input
}

func resolveValkeyCelery(spec *supersetv1alpha1.ValkeyCelerySpec, defaultDB int32) supersetconfig.ValkeyCeleryInput {
	input := supersetconfig.ValkeyCeleryInput{Database: defaultDB}
	if spec == nil {
		return input
	}
	if spec.Disabled != nil && *spec.Disabled {
		input.Disabled = true
	}
	if spec.Database != nil {
		input.Database = *spec.Database
	}
	return input
}

func resolveValkeyResults(spec *supersetv1alpha1.ValkeyResultsBackendSpec, defaultDB int32, defaultPrefix string) supersetconfig.ValkeyResultsInput {
	input := supersetconfig.ValkeyResultsInput{
		Database:  defaultDB,
		KeyPrefix: defaultPrefix,
	}
	if spec == nil {
		return input
	}
	if spec.Disabled != nil && *spec.Disabled {
		input.Disabled = true
	}
	if spec.Database != nil {
		input.Database = *spec.Database
	}
	if spec.KeyPrefix != nil {
		input.KeyPrefix = *spec.KeyPrefix
	}
	return input
}

// --- Secret env var collection ---

// collectSecretEnvVars gathers env vars for SECRET_KEY, metastore fields, valkey, and the
// instance name. The instance name is exposed so admins can compute instance-scoped values
// (e.g. Celery queue names) from raw Python in spec.config.

// isDevEnvironment reports whether the CR is in Development mode. Inline secret
// literals are only honored in Development. Re-checking here (not only via CEL)
// keeps the controller defensive against a CR that slips past admission —
// upgrades from older CRD versions, direct etcd writes, or an apiserver without
// CEL — so such a CR can never materialize an inline secret into a pod spec.
// Mirrors the defensive createDatabaseEnabled precedent.
func isDevEnvironment(spec *supersetv1alpha1.SupersetSpec) bool {
	return spec.Environment != nil && *spec.Environment == supersetv1alpha1.EnvironmentDevelopment
}

func collectSecretEnvVars(spec *supersetv1alpha1.SupersetSpec, parentName string) []corev1.EnvVar {
	envs := []corev1.EnvVar{
		{Name: naming.EnvInstanceName, Value: parentName},
	}
	isDev := isDevEnvironment(spec)

	// SUPERSET_OPERATOR__SECRET_KEY — rendered into superset_config.py as SECRET_KEY.
	if isDev && spec.SecretKey != nil {
		envs = append(envs, corev1.EnvVar{
			Name:  naming.EnvSecretKey,
			Value: *spec.SecretKey,
		})
	} else if spec.SecretKeyFrom != nil {
		envs = append(envs, corev1.EnvVar{
			Name:      naming.EnvSecretKey,
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: spec.SecretKeyFrom},
		})
	}

	// SUPERSET_OPERATOR__PREVIOUS_SECRET_KEY — for key rotation.
	if isDev && spec.PreviousSecretKey != nil {
		envs = append(envs, corev1.EnvVar{
			Name:  naming.EnvPreviousSecretKey,
			Value: *spec.PreviousSecretKey,
		})
	} else if spec.PreviousSecretKeyFrom != nil {
		envs = append(envs, corev1.EnvVar{
			Name:      naming.EnvPreviousSecretKey,
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: spec.PreviousSecretKeyFrom},
		})
	}

	// Metastore env vars.
	if spec.Metastore != nil {
		if isDev && spec.Metastore.URI != nil {
			envs = append(envs, corev1.EnvVar{
				Name:  naming.EnvDatabaseURI,
				Value: *spec.Metastore.URI,
			})
		} else if spec.Metastore.URIFrom != nil {
			envs = append(envs, corev1.EnvVar{
				Name:      naming.EnvDatabaseURI,
				ValueFrom: &corev1.EnvVarSource{SecretKeyRef: spec.Metastore.URIFrom},
			})
		} else if isStructuredMetastore(spec.Metastore) {
			envs = append(envs, structuredMetastoreEnvVars(spec.Metastore, isDev)...)
		}
	}

	// Valkey env vars.
	if spec.Valkey != nil && spec.Valkey.Connection != nil {
		conn := spec.Valkey.Connection
		envs = append(envs, literalOrSecretEnv(naming.EnvValkeyHost, conn.Host, conn.HostFrom))
		envs = append(envs, literalInt32OrSecretEnv(naming.EnvValkeyPort, conn.Port, conn.PortFrom, 6379))
		if conn.Username != nil || conn.UsernameFrom != nil {
			envs = append(envs, literalOrSecretEnv(naming.EnvValkeyUser, conn.Username, conn.UsernameFrom))
		}
		if isDev && conn.Password != nil {
			envs = append(envs, corev1.EnvVar{Name: naming.EnvValkeyPass, Value: *conn.Password})
		} else if conn.PasswordFrom != nil {
			envs = append(envs, corev1.EnvVar{
				Name:      naming.EnvValkeyPass,
				ValueFrom: &corev1.EnvVarSource{SecretKeyRef: conn.PasswordFrom},
			})
		}
	}

	return envs
}

func isStructuredMetastore(metastore *supersetv1alpha1.MetastoreSpec) bool {
	return metastore != nil && metastore.Connection != nil &&
		(metastore.Connection.Host != nil || metastore.Connection.HostFrom != nil)
}

func literalOrSecretEnv(name string, literal *string, selector *corev1.SecretKeySelector) corev1.EnvVar {
	if selector != nil {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: selector}}
	}
	return corev1.EnvVar{Name: name, Value: derefOrDefault(literal, "")}
}

func literalInt32OrSecretEnv(name string, literal *int32, selector *corev1.SecretKeySelector, defaultValue int32) corev1.EnvVar {
	if selector != nil {
		return literalOrSecretEnv(name, nil, selector)
	}
	if literal != nil {
		defaultValue = *literal
	}
	return corev1.EnvVar{Name: name, Value: fmt.Sprintf("%d", defaultValue)}
}

// structuredMetastoreEnvVars builds the connection env vars shared by
// Superset components, lifecycle Jobs, and the create-database init container.
func structuredMetastoreEnvVars(metastore *supersetv1alpha1.MetastoreSpec, isDev bool) []corev1.EnvVar {
	if metastore == nil || metastore.Connection == nil {
		return nil
	}
	conn := metastore.Connection
	envs := []corev1.EnvVar{
		literalOrSecretEnv(naming.EnvDBHost, conn.Host, conn.HostFrom),
	}
	envs = append(envs, literalInt32OrSecretEnv(naming.EnvDBPort, conn.Port, conn.PortFrom, defaultDBPort(metastore.Type)))
	envs = append(envs,
		literalOrSecretEnv(naming.EnvDBName, conn.Database, conn.DatabaseFrom),
		literalOrSecretEnv(naming.EnvDBUser, conn.Username, conn.UsernameFrom),
	)
	if isDev && conn.Password != nil {
		envs = append(envs, corev1.EnvVar{Name: naming.EnvDBPass, Value: *conn.Password})
	} else if conn.PasswordFrom != nil {
		envs = append(envs, literalOrSecretEnv(naming.EnvDBPass, nil, conn.PasswordFrom))
	}
	return envs
}

func derefOrDefault[T any](ptr *T, def T) T {
	if ptr != nil {
		return *ptr
	}
	return def
}

func defaultDBPort(dbType *supersetv1alpha1.DatabaseType) int32 {
	if dbType != nil && *dbType == supersetv1alpha1.DatabaseTypeMySQL {
		return 3306
	}
	return 5432
}

// --- Operator-injected volumes/env/mounts ---

func buildOperatorInjected(renderedConfig, bootstrapScript, resourceBaseName, forceReload string, logLevel supersetv1alpha1.LogLevel, configEnvVars []corev1.EnvVar) *resolution.OperatorInjected {
	injected := &resolution.OperatorInjected{}

	if renderedConfig != "" || bootstrapScript != "" {
		// Config volume + mount.
		injected.Volumes = append(injected.Volumes, corev1.Volume{
			Name: configVolumeName,
			ConfigMap: &corev1.ConfigMapVolumeSource{
				Name: naming.ConfigMapName(resourceBaseName),
			},
		})
		injected.VolumeMounts = append(injected.VolumeMounts, corev1.VolumeMount{
			Name:      configVolumeName,
			MountPath: configMountPath,
			ReadOnly:  true,
		})
	}

	// Add config-derived env vars (secret key, metastore fields, etc.).
	injected.Env = append(injected.Env, configEnvVars...)

	// ForceReload propagated via env var (triggers pod restart on change).
	if forceReload != "" {
		injected.Env = append(injected.Env, corev1.EnvVar{
			Name:  naming.EnvForceReload,
			Value: forceReload,
		})
	}

	// Log level read by the rendered LOG_LEVEL line. Kept out of
	// collectSecretEnvVars so it never changes the init task's EnvHash: a level
	// change rolls component pods but does not re-run lifecycle tasks.
	if logLevel != "" {
		injected.Env = append(injected.Env, corev1.EnvVar{
			Name:  naming.EnvLogLevel,
			Value: supersetconfig.PythonLogLevel(logLevel),
		})
	}

	return injected
}

// --- Resolution output -> CRD type mapping ---

// flatSpecFromResolution converts a FlatSpec into a FlatComponentSpec.
// When imageOverride is non-nil, its Tag and/or Repository override the parent image.
// saName is set on the FlatComponentSpec so it propagates to Deployment pods.
func flatSpecFromResolution(flat *resolution.FlatSpec, parentImage *supersetv1alpha1.ImageSpec, imageOverride *supersetv1alpha1.ImageOverrideSpec, saName string) supersetv1alpha1.FlatComponentSpec {
	// Nil replicas leave Deployment.spec.replicas to the external controller.
	var replicas *int32
	if !flat.ExternalScaling {
		r := flat.Replicas
		replicas = &r
	}
	image := *parentImage
	if imageOverride != nil {
		if imageOverride.Tag != nil {
			image.Tag = *imageOverride.Tag
		}
		if imageOverride.Repository != nil {
			image.Repository = *imageOverride.Repository
		}
		if imageOverride.PullPolicy != nil {
			image.PullPolicy = *imageOverride.PullPolicy
		}
	}
	return supersetv1alpha1.FlatComponentSpec{
		Image:               image,
		Replicas:            replicas,
		DeploymentTemplate:  flat.DeploymentTemplate,
		PodTemplate:         flat.PodTemplate,
		ServiceAccountName:  saName,
		Autoscaling:         flat.Autoscaling,
		PodDisruptionBudget: flat.PodDisruptionBudget,
	}
}
