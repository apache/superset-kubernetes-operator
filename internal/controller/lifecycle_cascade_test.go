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
	"testing"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

// TestLifecycleChecksumsSurviveOperatorUpgrade pins the task checksums the
// operator computed in earlier releases. If they drift, every existing
// Superset re-runs migrate, with a drain, when the operator is upgraded.
func TestLifecycleChecksumsSurviveOperatorUpgrade(t *testing.T) {
	// These checksums were produced by running walkLifecycleCascade for the
	// Superset below on main. They stand in for what is already stored in
	// status.lifecycle.lastCompletedChecksums on deployed clusters.
	//
	// The migrate checksum comes from main at c2192fd (0.4.0 plus later
	// fixes). The init checksum comes from main at 352b51a: #487 deliberately
	// changed it by adding LOG_LEVEL to the rendered config, and its changelog
	// says init re-runs once on upgrade.
	//
	// Do not update them to make this test pass. A failure here means the
	// change alters the migrate or init checksum of a resource whose spec
	// didn't change, so upgrading the operator would re-run those tasks, and
	// migrate's drain, on every existing Superset. Change the checksum inputs
	// so these values still match. Update them only for a deliberate, released
	// checksum change, called out in the changelog, and say so in the PR.
	const (
		migrateChecksum = "sha256:2345b63b54878637233197fabad5bc90ffb41e52788698fb48a078cd8ff15dfc"
		initChecksum    = "sha256:de3629f2378efdf71d4b7f9a3c5a08e3031a2bdf3ca142f0d8c84c760cc3d6cc"
	)
	r := &SupersetReconciler{}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "test-uid",
		Spec: supersetv1alpha1.SupersetSpec{
			Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.0"},
		},
		Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{
			Migrate: &supersetv1alpha1.TaskRefStatus{State: supersetv1alpha1.TaskStateComplete},
			LastCompletedChecksums: map[string]string{
				taskTypeMigrate: migrateChecksum,
				taskTypeInit:    initChecksum,
			},
		}},
	}

	if !r.allTasksStillComplete(superset, "config-checksum") {
		t.Fatalf("expected checksums recorded by the previous operator release to still match, got %#v",
			r.walkLifecycleCascade(superset, "config-checksum"))
	}
}
