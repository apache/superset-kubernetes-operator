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
	"time"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

func TestTaskMaxRetriesValue(t *testing.T) {
	r := &SupersetReconciler{}

	t.Run("defaults when unset", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Migrate: &supersetv1alpha1.MigrateTaskSpec{}},
		}}
		assert.Equal(t, int32(3), r.taskMaxRetriesValue(superset, taskTypeMigrate))
	})

	t.Run("defaults when lifecycle nil", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{}
		assert.Equal(t, int32(3), r.taskMaxRetriesValue(superset, taskTypeMigrate))
	})

	t.Run("uses explicit value", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Migrate: &supersetv1alpha1.MigrateTaskSpec{
				MaxRetries: new(int32(7)),
			}},
		}}
		assert.Equal(t, int32(7), r.taskMaxRetriesValue(superset, taskTypeMigrate))
	})

	t.Run("defaults for unknown task type", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{}
		assert.Equal(t, int32(3), r.taskMaxRetriesValue(superset, "Bogus"))
	})
}

func TestTaskTimeoutValue(t *testing.T) {
	r := &SupersetReconciler{}

	t.Run("defaults when unset", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Migrate: &supersetv1alpha1.MigrateTaskSpec{}},
		}}
		assert.Equal(t, 300*time.Second, r.taskTimeoutValue(superset, taskTypeMigrate))
	})

	t.Run("uses explicit value", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Migrate: &supersetv1alpha1.MigrateTaskSpec{
				Timeout: &metav1.Duration{Duration: 90 * time.Second},
			}},
		}}
		assert.Equal(t, 90*time.Second, r.taskTimeoutValue(superset, taskTypeMigrate))
	})

	t.Run("defaults for unknown task type", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{}
		assert.Equal(t, 300*time.Second, r.taskTimeoutValue(superset, "Bogus"))
	})
}

func TestTaskRetentionPolicyValue(t *testing.T) {
	r := &SupersetReconciler{}

	t.Run("defaults when unset", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{},
		}}
		assert.EqualValues(t, "RetainOnFailure", r.taskRetentionPolicyValue(superset, taskTypeInit))
	})

	t.Run("uses lifecycle-level policy", func(t *testing.T) {
		policy := supersetv1alpha1.PodRetentionPolicyDelete
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				PodRetention: &supersetv1alpha1.PodRetentionSpec{Policy: &policy},
			},
		}}
		assert.EqualValues(t, "Delete", r.taskRetentionPolicyValue(superset, taskTypeInit))
	})

	t.Run("seed-specific policy overrides lifecycle-level", func(t *testing.T) {
		lifecyclePolicy := supersetv1alpha1.PodRetentionPolicyRetain
		seedPolicy := supersetv1alpha1.PodRetentionPolicyDelete
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				PodRetention: &supersetv1alpha1.PodRetentionSpec{Policy: &lifecyclePolicy},
				Seed: &supersetv1alpha1.SeedTaskSpec{
					PodRetention: &supersetv1alpha1.PodRetentionSpec{Policy: &seedPolicy},
				},
			},
		}}
		assert.EqualValues(t, "Delete", r.taskRetentionPolicyValue(superset, taskTypeSeed))
	})
}

func TestTaskUsesSupersetConfig(t *testing.T) {
	want := map[string]bool{
		taskTypeSeed:    false,
		taskTypeBackup:  false,
		taskTypeMigrate: true,
		taskTypeRotate:  true,
		taskTypeInit:    true,
	}
	for _, desc := range lifecycleTaskDescriptors {
		expected, ok := want[desc.TaskType]
		if !assert.Truef(t, ok, "descriptor %s missing from expectations", desc.TaskType) {
			continue
		}
		assert.Equalf(t, expected, taskUsesSupersetConfig(desc.TaskType), "task %s", desc.TaskType)
	}
	assert.True(t, taskUsesSupersetConfig("Bogus"), "unknown task types default to Superset-image tasks")
}

func TestBuildTaskFlatSpecUsesToolBuilderForSeed(t *testing.T) {
	r := &SupersetReconciler{}
	superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.1.0"},
		Metastore: &supersetv1alpha1.MetastoreSpec{
			Host:     new("db"),
			Database: new("superset"),
			Username: new("superset"),
		},
		Lifecycle: &supersetv1alpha1.LifecycleSpec{Seed: &supersetv1alpha1.SeedTaskSpec{
			Source: supersetv1alpha1.SeedSourceSpec{Host: "src", Database: "superset", Username: "ro"},
		}},
	}}
	superset.Name = "test"

	flat, rendered := r.buildTaskFlatSpec(superset, taskTypeSeed, nil, "", nil, "sa")
	assert.Empty(t, rendered, "seed renders no superset_config.py")
	assert.Equal(t, supersetv1alpha1.ImageSpec{Repository: "postgres", Tag: "17-alpine"}, flat.Image)

	flat, rendered = r.buildTaskFlatSpec(superset, taskTypeMigrate, defaultMigrateCommand(superset), "", nil, "sa")
	assert.NotEmpty(t, rendered, "migrate renders superset_config.py")
	assert.Equal(t, "apache/superset", flat.Image.Repository)
}

func TestGetUpgradeMode(t *testing.T) {
	t.Run("defaults to Automatic when lifecycle nil", func(t *testing.T) {
		assert.EqualValues(t, "Automatic", getUpgradeMode(&supersetv1alpha1.Superset{}))
	})

	t.Run("defaults to Automatic when unset", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{},
		}}
		assert.EqualValues(t, "Automatic", getUpgradeMode(superset))
	})

	t.Run("returns Supervised when set", func(t *testing.T) {
		mode := supersetv1alpha1.UpgradeModeSupervised
		superset := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{UpgradeMode: &mode},
		}}
		assert.EqualValues(t, "Supervised", getUpgradeMode(superset))
	})
}

func TestSuffixForTaskType(t *testing.T) {
	tests := []struct {
		taskType string
		want     string
	}{
		{taskTypeSeed, "-seed"},
		{taskTypeMigrate, "-migrate"},
		{taskTypeRotate, "-rotate"},
		{taskTypeInit, "-init"},
		{"Bogus", "-bogus"},
	}
	for _, tt := range tests {
		t.Run(tt.taskType, func(t *testing.T) {
			assert.Equal(t, tt.want, suffixForTaskType(tt.taskType))
		})
	}
}

func TestDefaultMigrateCommand(t *testing.T) {
	t.Run("default db upgrade", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{}
		got := defaultMigrateCommand(s)
		assert.Equal(t, []string{"/bin/sh", "-c", "superset db upgrade"}, got)
	})

	t.Run("user override wins", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Migrate: &supersetv1alpha1.MigrateTaskSpec{
				Command: []string{"superset", "db", "stamp", "head"},
			}},
		}}
		got := defaultMigrateCommand(s)
		assert.Equal(t, []string{"superset", "db", "stamp", "head"}, got)
	})

	t.Run("bootstrap script is prepended to the default", func(t *testing.T) {
		script := "pip install foo"
		s := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			BootstrapScript: &script,
		}}
		got := defaultMigrateCommand(s)
		want := []string{"/bin/sh", "-c",
			". '/app/pythonpath/superset_bootstrap.sh'; superset db upgrade"}
		assert.Equal(t, want, got)
	})
}

func TestDefaultInitCommand(t *testing.T) {
	t.Run("default superset init", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{}
		got := defaultInitCommand(s)
		assert.Equal(t, []string{"/bin/sh", "-c", "superset init"}, got)
	})

	t.Run("user override wins", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Init: &supersetv1alpha1.InitTaskSpec{
				Command: []string{"echo", "custom"},
			}},
		}}
		got := defaultInitCommand(s)
		assert.Equal(t, []string{"echo", "custom"}, got)
	})

	t.Run("bootstrap script is prepended to the default", func(t *testing.T) {
		script := "pip install foo"
		s := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			BootstrapScript: &script,
		}}
		got := defaultInitCommand(s)
		want := []string{"/bin/sh", "-c",
			". '/app/pythonpath/superset_bootstrap.sh'; superset init"}
		assert.Equal(t, want, got)
	})

	t.Run("admin user is appended before bootstrap wrapping", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{Spec: supersetv1alpha1.SupersetSpec{
			Environment: new(supersetv1alpha1.EnvironmentDevelopment),
			Lifecycle: &supersetv1alpha1.LifecycleSpec{Init: &supersetv1alpha1.InitTaskSpec{
				AdminUser: &supersetv1alpha1.AdminUserSpec{},
			}},
		}}
		got := defaultInitCommand(s)
		want := []string{"/bin/sh", "-c", `superset init && (superset fab create-admin` +
			` --username "$SUPERSET_OPERATOR__ADMIN_USERNAME"` +
			` --password "$SUPERSET_OPERATOR__ADMIN_PASSWORD"` +
			` --firstname "$SUPERSET_OPERATOR__ADMIN_FIRST_NAME"` +
			` --lastname "$SUPERSET_OPERATOR__ADMIN_LAST_NAME"` +
			` --email "$SUPERSET_OPERATOR__ADMIN_EMAIL"` +
			` || true)`}
		assert.Equal(t, want, got)
	})
}
