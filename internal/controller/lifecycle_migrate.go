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
	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

// migrateInputs returns the migrate-specific inputs that contribute to its step
// checksum. Migrate is driven by the Superset release and intentionally ignores
// most config changes — a config tweak alone must not re-run migrations.
//
// The image input is the full lifecycle image, except when the last migrate
// completed on an image of the same release (see sameRelease): then the image
// recorded for that run is hashed instead, so a rebuild or build variant of
// the same release (6.0.0 → 6.0.0-py312) leaves the checksum, and the
// database schema, untouched and migrate and its drain are skipped. Hashing
// the recorded image rather than a parsed version keeps checksums computed by
// earlier operator releases valid, so upgrading the operator doesn't re-run
// migrate. Tags whose release can't be determined re-run migrate on any change.
// Only a completed migrate is reused: a failed one (say, on a lean image
// without database drivers) must re-run on another build of the release,
// even after its Job is gone and nothing else would retry it.
//
// When
// createDatabase is true, the migrate Job carries a create-database init
// container that reads the structured metastore target; changes to that
// target (literal values or Secret selector identities) must re-run migrate so
// the init container actually executes against the new server. Secret contents
// remain intentionally unreadable to the operator, so changing data behind an
// unchanged selector requires an explicit migrate trigger. The flag itself is
// also included so toggling it re-runs migrate. The init container's rendered
// script body is included too: the script is operator-rendered (not user
// spec) and changes when the operator binary is upgraded with a fix or
// hardening, so a checksum bump is what lets a fixed operator retry after a
// previously failed run.
func (r *SupersetReconciler) migrateInputs(superset *supersetv1alpha1.Superset) any {
	image := resolveLifecycleImage(&superset.Spec.Image, lifecycleImageOverride(superset))
	if superset.Status.Lifecycle != nil {
		if last := superset.Status.Lifecycle.Migrate; last != nil &&
			last.State == supersetv1alpha1.TaskStateComplete && sameRelease(last.Image, image) {
			image = last.Image
		}
	}
	trigger := ""
	if superset.Spec.Lifecycle != nil && superset.Spec.Lifecycle.Migrate != nil {
		trigger = derefOrDefault(superset.Spec.Lifecycle.Migrate.Trigger, "")
	}
	createDatabase := false
	var target struct {
		Type            supersetv1alpha1.DatabaseType
		Host            string
		Port            int32
		Database        string
		Username        string
		SelectorRefHash string `json:",omitempty"`
	}
	var initContainerScript string
	if superset.Spec.Metastore != nil && superset.Spec.Metastore.CreateDatabase != nil && *superset.Spec.Metastore.CreateDatabase {
		createDatabase = true
		m := superset.Spec.Metastore
		target.Type = derefOrDefault(m.Type, supersetv1alpha1.DatabaseTypePostgreSQL)
		target.Host = derefOrDefault(m.Host, "")
		target.Port = defaultDBPort(m.Type)
		if m.Port != nil {
			target.Port = *m.Port
		}
		target.Database = derefOrDefault(m.Database, "")
		target.Username = derefOrDefault(m.Username, "")
		if m.HostFrom != nil || m.PortFrom != nil || m.DatabaseFrom != nil || m.UsernameFrom != nil {
			target.SelectorRefHash = computeChecksum(struct {
				Host     any
				Port     any
				Database any
				Username any
			}{m.HostFrom, m.PortFrom, m.DatabaseFrom, m.UsernameFrom})
		}
		initContainerScript = createDatabasePostgresScript
		if target.Type == supersetv1alpha1.DatabaseTypeMySQL {
			initContainerScript = createDatabaseMySQLScript
		}
	}
	return struct {
		Image               string
		Trigger             string
		BootstrapScript     string
		CreateDatabase      bool
		Target              any
		InitContainerScript string
	}{
		Image:               image,
		Trigger:             trigger,
		BootstrapScript:     effectiveLifecycleBootstrapScript(&superset.Spec),
		CreateDatabase:      createDatabase,
		Target:              target,
		InitContainerScript: initContainerScript,
	}
}

// defaultMigrateCommand returns the user override or the standard
// `superset db upgrade` command.
func defaultMigrateCommand(superset *supersetv1alpha1.Superset) []string {
	if superset.Spec.Lifecycle != nil && superset.Spec.Lifecycle.Migrate != nil && len(superset.Spec.Lifecycle.Migrate.Command) > 0 {
		return superset.Spec.Lifecycle.Migrate.Command
	}
	return withBootstrapScript([]string{bootstrapShell, "-c", "superset db upgrade"}, effectiveLifecycleBootstrapScript(&superset.Spec))
}
