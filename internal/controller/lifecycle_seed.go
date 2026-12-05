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
	"strings"

	corev1 "k8s.io/api/core/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	naming "github.com/apache/superset-kubernetes-operator/internal/common"
	"github.com/apache/superset-kubernetes-operator/internal/resolution"
)

// seedInputs returns the seed-specific inputs that contribute to its step checksum.
func (r *SupersetReconciler) seedInputs(superset *supersetv1alpha1.Superset) any {
	seed := superset.Spec.Lifecycle.Seed
	targetImage := resolveLifecycleImage(&superset.Spec.Image, lifecycleImageOverride(superset))
	return struct {
		Image            supersetv1alpha1.ImageSpec
		TargetImage      string
		Trigger          string
		ScheduleTick     string
		Source           seedSourceChecksumInput
		ExcludeTables    []string
		ExcludeTableData []string
		PostSeedSQL      []string
	}{
		Image:            resolveSeedImage(seed, seedDatabaseType(&superset.Spec)),
		TargetImage:      targetImage,
		Trigger:          derefOrDefault(seed.Trigger, ""),
		ScheduleTick:     r.scheduleTick(seed.CronSchedule),
		Source:           seedSourceChecksumInputFrom(seed.Source, seedDatabaseType(&superset.Spec)),
		ExcludeTables:    seed.ExcludeTables,
		ExcludeTableData: seed.ExcludeTableData,
		PostSeedSQL:      seed.PostSeedSQL,
	}
}

// seedSourceChecksumInput keeps the seed checksum's source shape from when the
// source spec carried its connection fields directly (before they moved under
// `connection`), so upgrading the operator does not change the checksum and
// trigger a destructive re-seed. The source type is stored separately for the
// same reason (it moved from the source spec to the metastore).
type seedSourceChecksumInput struct {
	Type *supersetv1alpha1.DatabaseType `json:"type,omitempty"`
	// Host is kept for checksum-shape compatibility with pre-refactor
	// operators; the current SeedSourceSpec forbids inline host, so it is
	// always empty.
	Host string `json:"host,omitempty"`
	// Reference to a Secret key containing the source database hostname.
	// Mutually exclusive with host.
	// +optional
	HostFrom *corev1.SecretKeySelector `json:"hostFrom,omitempty"`
	// Source database port. Defaults to 5432 (PostgreSQL) or 3306 (MySQL) based on metastore.type.
	// +optional
	Port *int32 `json:"port,omitempty"`
	// Reference to a Secret key containing the source database port as a decimal string.
	// Mutually exclusive with port.
	// +optional
	PortFrom *corev1.SecretKeySelector `json:"portFrom,omitempty"`
	// Database name on the source server.
	// Mutually exclusive with databaseFrom.
	// +optional
	Database string `json:"database,omitempty"`
	// Reference to a Secret key containing the source database name.
	// Mutually exclusive with database.
	// +optional
	DatabaseFrom *corev1.SecretKeySelector `json:"databaseFrom,omitempty"`
	// Username for the source database (should have read-only access).
	// Mutually exclusive with usernameFrom.
	// +optional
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

// seedSourceChecksumInputFrom projects the current SeedSourceSpec onto the
// legacy flat checksum shape (see seedSourceChecksumInput) so the serialized
// checksum input is identical to what pre-refactor operators produced. The
// SecretKeySelectors serialize as name+key only, so Secret values never
// contribute to the checksum.
func seedSourceChecksumInputFrom(src supersetv1alpha1.SeedSourceSpec, dbType *supersetv1alpha1.DatabaseType) seedSourceChecksumInput {
	in := seedSourceChecksumInput{Type: dbType}
	if src.Connection != nil {
		in.Host = derefOrDefault(src.Connection.Host, "")
		in.HostFrom = src.Connection.HostFrom
		in.Port = src.Connection.Port
		in.PortFrom = src.Connection.PortFrom
		in.Database = derefOrDefault(src.Connection.Database, "")
		in.DatabaseFrom = src.Connection.DatabaseFrom
		in.Username = derefOrDefault(src.Connection.Username, "")
		in.UsernameFrom = src.Connection.UsernameFrom
		in.Password = src.Connection.Password
		in.PasswordFrom = src.Connection.PasswordFrom
	}
	return in
}

// seedDatabaseType returns the database type of the seed source and target,
// which is always the metastore type.
func seedDatabaseType(spec *supersetv1alpha1.SupersetSpec) *supersetv1alpha1.DatabaseType {
	if spec.Metastore == nil {
		return nil
	}
	return spec.Metastore.Type
}

// buildSeedCommand constructs the pg_dump|psql or mysqldump|mysql streaming command
// from the seed spec. Returns the user's custom command if specified.
func (r *SupersetReconciler) buildSeedCommand(superset *supersetv1alpha1.Superset) []string {
	seed := superset.Spec.Lifecycle.Seed
	if len(seed.Command) > 0 {
		return seed.Command
	}

	if dbType := seedDatabaseType(&superset.Spec); dbType != nil && *dbType == supersetv1alpha1.DatabaseTypeMySQL {
		return []string{bootstrapShell, "-c", buildMySQLSeedScript(seed)}
	}
	return []string{bootstrapShell, "-c", buildPostgresSeedScript(seed)}
}

func buildPostgresSeedScript(seed *supersetv1alpha1.SeedTaskSpec) string {
	var b strings.Builder
	b.WriteString(`set -e
SUPERSET_OPERATOR__DB_HOST=$(printf '%s' "$SUPERSET_OPERATOR__DB_HOST" | tr -d '[:space:]')
SUPERSET_OPERATOR__DB_PORT=$(printf '%s' "$SUPERSET_OPERATOR__DB_PORT" | tr -d '[:space:]')
SUPERSET_OPERATOR__SEED_SRC_HOST=$(printf '%s' "$SUPERSET_OPERATOR__SEED_SRC_HOST" | tr -d '[:space:]')
SUPERSET_OPERATOR__SEED_SRC_PORT=$(printf '%s' "$SUPERSET_OPERATOR__SEED_SRC_PORT" | tr -d '[:space:]')
PGPASSWORD="$SUPERSET_OPERATOR__DB_PASS" dropdb --if-exists -h "$SUPERSET_OPERATOR__DB_HOST" -p "$SUPERSET_OPERATOR__DB_PORT" -U "$SUPERSET_OPERATOR__DB_USER" "$SUPERSET_OPERATOR__DB_NAME"
PGPASSWORD="$SUPERSET_OPERATOR__DB_PASS" createdb -h "$SUPERSET_OPERATOR__DB_HOST" -p "$SUPERSET_OPERATOR__DB_PORT" -U "$SUPERSET_OPERATOR__DB_USER" "$SUPERSET_OPERATOR__DB_NAME"
PGPASSWORD="$SUPERSET_OPERATOR__SEED_SRC_PASS" pg_dump -h "$SUPERSET_OPERATOR__SEED_SRC_HOST" -p "$SUPERSET_OPERATOR__SEED_SRC_PORT" -U "$SUPERSET_OPERATOR__SEED_SRC_USER" --no-owner --no-privileges`)

	for _, t := range seed.ExcludeTables {
		fmt.Fprintf(&b, ` --exclude-table=%s`, shellQuote(t))
	}
	for _, t := range seed.ExcludeTableData {
		fmt.Fprintf(&b, ` --exclude-table-data=%s`, shellQuote(t))
	}

	b.WriteString(` "$SUPERSET_OPERATOR__SEED_SRC_DB" | PGPASSWORD="$SUPERSET_OPERATOR__DB_PASS" psql -h "$SUPERSET_OPERATOR__DB_HOST" -p "$SUPERSET_OPERATOR__DB_PORT" -U "$SUPERSET_OPERATOR__DB_USER" "$SUPERSET_OPERATOR__DB_NAME"`)

	for _, sql := range seed.PostSeedSQL {
		fmt.Fprintf(&b, "\nPGPASSWORD=\"$SUPERSET_OPERATOR__DB_PASS\" psql -h \"$SUPERSET_OPERATOR__DB_HOST\" -p \"$SUPERSET_OPERATOR__DB_PORT\" -U \"$SUPERSET_OPERATOR__DB_USER\" \"$SUPERSET_OPERATOR__DB_NAME\" -c %s", shellQuote(sql))
	}

	return b.String()
}

func buildMySQLSeedScript(seed *supersetv1alpha1.SeedTaskSpec) string {
	var b strings.Builder
	// Passwords are passed via the MYSQL_PWD environment variable rather than
	// -p"$PASS" so they never appear in the process argv (visible via ps or
	// /proc/<pid>/cmdline), mirroring lifecycle_create_db.go. The target
	// password is exported once at the top; every target mysql invocation
	// inherits it. The source mysqldump runs inside the pipeline subshell where
	// MYSQL_PWD is re-exported to the source password, so the two passwords
	// never collide. Empty passwords are left unset to support passwordless
	// auth (trust/IAM), matching the create-database helper.
	//
	// The target database identifier is backtick-quoted with internal backticks
	// doubled (MySQL's escape rule), and the backticks are backslash-escaped so
	// they reach mysql literally instead of triggering shell command
	// substitution inside the double-quoted -e argument.
	b.WriteString(`set -e
SUPERSET_OPERATOR__DB_HOST=$(printf '%s' "$SUPERSET_OPERATOR__DB_HOST" | tr -d '[:space:]')
SUPERSET_OPERATOR__DB_PORT=$(printf '%s' "$SUPERSET_OPERATOR__DB_PORT" | tr -d '[:space:]')
SUPERSET_OPERATOR__SEED_SRC_HOST=$(printf '%s' "$SUPERSET_OPERATOR__SEED_SRC_HOST" | tr -d '[:space:]')
SUPERSET_OPERATOR__SEED_SRC_PORT=$(printf '%s' "$SUPERSET_OPERATOR__SEED_SRC_PORT" | tr -d '[:space:]')
if [ -n "${SUPERSET_OPERATOR__DB_PASS:-}" ]; then export MYSQL_PWD="$SUPERSET_OPERATOR__DB_PASS"; fi
ESC_NAME=$(printf '%s' "$SUPERSET_OPERATOR__DB_NAME" | sed 's/` + "`" + `/` + "``" + `/g')
mysql -h "$SUPERSET_OPERATOR__DB_HOST" -P "$SUPERSET_OPERATOR__DB_PORT" -u "$SUPERSET_OPERATOR__DB_USER" -e "DROP DATABASE IF EXISTS \` + "`" + `${ESC_NAME}\` + "`" + `; CREATE DATABASE \` + "`" + `${ESC_NAME}\` + "`" + `;"
`)

	// mysqldump has no per-table --no-data flag, so emit two passes joined into
	// one stream: a schema-only pass for ExcludeTableData tables (preserves
	// CREATE TABLE plus per-table triggers, mirroring Postgres
	// --exclude-table-data which keeps everything except row data), then a
	// data pass that ignores both ExcludeTables and ExcludeTableData. The
	// combined stdout is piped to the target mysql client. The schema pass is
	// skipped when ExcludeTableData is empty so the existing single-pass
	// behaviour is preserved.
	mysqldumpHead := `mysqldump -h "$SUPERSET_OPERATOR__SEED_SRC_HOST" -P "$SUPERSET_OPERATOR__SEED_SRC_PORT" -u "$SUPERSET_OPERATOR__SEED_SRC_USER"`

	// Open the dump subshell and scope the source password to it only, so the
	// downstream target mysql keeps the target password exported above.
	b.WriteString(`( if [ -n "${SUPERSET_OPERATOR__SEED_SRC_PASS:-}" ]; then export MYSQL_PWD="$SUPERSET_OPERATOR__SEED_SRC_PASS"; fi ; `)
	if len(seed.ExcludeTableData) > 0 {
		fmt.Fprintf(&b, "%s --single-transaction --no-data", mysqldumpHead)
		b.WriteString(` "$SUPERSET_OPERATOR__SEED_SRC_DB"`)
		for _, t := range seed.ExcludeTableData {
			fmt.Fprintf(&b, ` %s`, shellQuote(t))
		}
		b.WriteString(" ; ")
	}

	fmt.Fprintf(&b, "%s --single-transaction --routines --triggers", mysqldumpHead)
	for _, t := range seed.ExcludeTables {
		fmt.Fprintf(&b, ` --ignore-table="$SUPERSET_OPERATOR__SEED_SRC_DB".%s`, shellQuote(t))
	}
	for _, t := range seed.ExcludeTableData {
		fmt.Fprintf(&b, ` --ignore-table="$SUPERSET_OPERATOR__SEED_SRC_DB".%s`, shellQuote(t))
	}
	b.WriteString(` "$SUPERSET_OPERATOR__SEED_SRC_DB" ) | mysql -h "$SUPERSET_OPERATOR__DB_HOST" -P "$SUPERSET_OPERATOR__DB_PORT" -u "$SUPERSET_OPERATOR__DB_USER" "$SUPERSET_OPERATOR__DB_NAME"`)

	for _, sql := range seed.PostSeedSQL {
		fmt.Fprintf(&b, "\nmysql -h \"$SUPERSET_OPERATOR__DB_HOST\" -P \"$SUPERSET_OPERATOR__DB_PORT\" -u \"$SUPERSET_OPERATOR__DB_USER\" \"$SUPERSET_OPERATOR__DB_NAME\" -e %s", shellQuote(sql))
	}

	return b.String()
}

// collectSeedEnvVars builds env vars for the seed task Job.
// Includes both source (SEED_SRC_*) and target (DB_*) connection details.
func collectSeedEnvVars(superset *supersetv1alpha1.Superset) []corev1.EnvVar {
	var envs []corev1.EnvVar
	seed := superset.Spec.Lifecycle.Seed
	spec := &superset.Spec
	isDev := isDevEnvironment(spec)

	// Source env vars. CEL validation enforces the required field
	// combinations on the source connection (hostFrom is required and
	// inline host is not allowed; database/databaseFrom and
	// username/usernameFrom pairs are each exactly one), so each var
	// below always resolves from exactly one of its sources.
	if seed.Source.Connection != nil {
		src := seed.Source.Connection
		envs = append(envs, literalOrSecretEnv(naming.EnvSeedSrcHost, src.Host, src.HostFrom))
		envs = append(envs, literalInt32OrSecretEnv(naming.EnvSeedSrcPort, src.Port, src.PortFrom, defaultDBPort(seedDatabaseType(spec))))
		envs = append(envs,
			literalOrSecretEnv(naming.EnvSeedSrcDB, src.Database, src.DatabaseFrom),
			literalOrSecretEnv(naming.EnvSeedSrcUser, src.Username, src.UsernameFrom),
		)
		if isDev && src.Password != nil {
			envs = append(envs, corev1.EnvVar{Name: naming.EnvSeedSrcPass, Value: *src.Password})
		} else if src.PasswordFrom != nil {
			envs = append(envs, literalOrSecretEnv(naming.EnvSeedSrcPass, nil, src.PasswordFrom))
		}
	}

	// Target env vars (from spec.metastore; seed requires structured metastore).
	if isStructuredMetastore(spec.Metastore) {
		envs = append(envs, structuredMetastoreEnvVars(spec.Metastore, isDev)...)
	}

	return envs
}

// resolveSeedImage determines the image for the seed pod. Defaults are
// type-aware: postgres:17-alpine for PostgreSQL, mysql:8.4 for MySQL. Partial user specs inherit the default repository or tag for omitted
// fields rather than the Superset image (which would be incorrect for a
// database tooling container).
func resolveSeedImage(seed *supersetv1alpha1.SeedTaskSpec, dbType *supersetv1alpha1.DatabaseType) supersetv1alpha1.ImageSpec {
	defaultRef := naming.SeedImagePostgres
	if dbType != nil && *dbType == supersetv1alpha1.DatabaseTypeMySQL {
		defaultRef = naming.SeedImageMySQL
	}
	defRepo, defTag := splitImageRef(defaultRef)
	return resolveContainerImage(seed.Image, defRepo, defTag)
}

// resolveContainerImage merges a user-provided ContainerImageSpec with
// context-specific defaults. Fields the user set win; omitted fields fall back
// to the supplied defaults.
func resolveContainerImage(spec *supersetv1alpha1.ContainerImageSpec, defaultRepo, defaultTag string) supersetv1alpha1.ImageSpec {
	if spec == nil {
		return supersetv1alpha1.ImageSpec{Repository: defaultRepo, Tag: defaultTag}
	}
	img := supersetv1alpha1.ImageSpec{
		Repository:  spec.Repository,
		Tag:         spec.Tag,
		PullPolicy:  spec.PullPolicy,
		PullSecrets: spec.PullSecrets,
	}
	if img.Repository == "" {
		img.Repository = defaultRepo
	}
	if img.Tag == "" {
		img.Tag = defaultTag
	}
	return img
}

func splitImageRef(ref string) (string, string) {
	if repo, tag, ok := strings.CutLast(ref, ":"); ok {
		return repo, tag
	}
	return ref, defaultImageTag
}

// convertSeedComponent builds a minimal ComponentInput for the seed task Job.
func convertSeedComponent(seed *supersetv1alpha1.SeedTaskSpec, command []string) *resolution.ComponentInput {
	var pt *supersetv1alpha1.PodTemplate
	if seed.PodTemplate != nil {
		pt = seed.PodTemplate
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
