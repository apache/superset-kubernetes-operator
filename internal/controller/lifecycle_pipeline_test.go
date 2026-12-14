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
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

// TestLifecyclePipeline_FullSuccess walks the full seed → migrate → rotate →
// init pipeline through fake Job status transitions and asserts the lifecycle
// reaches Phase=Complete with no terminal failure. This locks in the cascade
// behavior end-to-end so a refactor that breaks task sequencing or status
// propagation will fail this test.
func TestLifecyclePipeline_FullSuccess(t *testing.T) {
	scheme := testScheme(t)
	devMode := supersetv1alpha1.EnvironmentDevelopment
	previousSecretKey := "old-key"
	metastoreHost := "postgres.default.svc"
	metastoreDB := "superset"
	metastoreUser := "superset"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Environment: &devMode,
			Image:       supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.1"},
			SecretKeyFrom: &corev1.SecretKeySelector{
				Name: "app-secret",
				Key:  "secret-key",
			},
			PreviousSecretKey: &previousSecretKey,
			Metastore: &supersetv1alpha1.MetastoreSpec{
				Host:     &metastoreHost,
				Database: &metastoreDB,
				Username: &metastoreUser,
				PasswordFrom: &corev1.SecretKeySelector{
					Name: "db-secret",
					Key:  "password",
				},
			},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				Seed: &supersetv1alpha1.SeedTaskSpec{
					Source: supersetv1alpha1.SeedSourceSpec{
						Host:     "pg-prod.svc",
						Database: "superset_prod",
						Username: "reader",
						PasswordFrom: &corev1.SecretKeySelector{
							Name: "src-secret",
							Key:  "password",
						},
					},
				},
				Migrate: &supersetv1alpha1.MigrateTaskSpec{},
				Rotate:  &supersetv1alpha1.RotateTaskSpec{},
				Init:    &supersetv1alpha1.InitTaskSpec{},
			},
		},
	}

	// Count task Job creations so the same-release step below can assert how
	// many times each task actually ran.
	jobsCreated := map[string]int{}
	c := interceptor.NewClient(fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		WithStatusSubresource(&supersetv1alpha1.Superset{}).
		Build(), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				jobsCreated[obj.GetName()]++
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(200)}

	expected := []string{taskTypeSeed, taskTypeMigrate, taskTypeRotate, taskTypeInit}
	for _, taskType := range expected {
		// Drive the pipeline until the next task's Job exists, then mark it
		// succeeded. Bound the loop to defend against an accidental infinite
		// reconcile in case of a regression.
		var advanced bool
		for range 8 {
			res, err := r.reconcileLifecycle(context.Background(), superset, "config-checksum", nil, "sa")
			if err != nil {
				t.Fatalf("reconcileLifecycle (%s): %v", taskType, err)
			}
			if res.TerminalFailure {
				t.Fatalf("unexpected terminal failure during %s: %#v", taskType, superset.Status)
			}

			job, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskType))
			if err != nil {
				t.Fatalf("get %s job: %v", taskType, err)
			}
			if job == nil {
				continue
			}
			if jobComplete(job) {
				advanced = true
				break
			}
			markJobSucceeded(t, c, job)
		}
		if !advanced {
			t.Fatalf("pipeline did not advance past %s task within iteration budget; status=%#v", taskType, superset.Status)
		}
	}

	res, err := r.reconcileLifecycle(context.Background(), superset, "config-checksum", nil, "sa")
	if err != nil {
		t.Fatalf("final reconcileLifecycle: %v", err)
	}
	if !res.Complete {
		t.Fatalf("expected lifecycle Complete=true after all tasks, got %#v (status=%#v)", res, superset.Status)
	}
	if got := superset.Status.Lifecycle.Phase; got != "Complete" && got != "Restoring" {
		t.Fatalf("expected final phase Complete or Restoring, got %q", got)
	}
	if !hasConditionReason(superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, "LifecycleComplete") {
		t.Fatalf("expected LifecycleComplete condition reason, got %#v", superset.Status.Conditions)
	}
	if superset.Status.LastLifecycleImage != "apache/superset:6.0.1" {
		t.Fatalf("expected LastLifecycleImage to advance to 6.0.1, got %q", superset.Status.LastLifecycleImage)
	}

	// A same-release image change with seed configured still re-runs migrate:
	// seed hashes the full image, and its new checksum cascades into migrate.
	// Migrate's own checksum then flips once. The first pass still sees the
	// completed 6.0.1 migrate and hashes that recorded image; the stale reset
	// sets migrate Pending, so the next pass hashes 6.0.1-py312. It must settle
	// with exactly one migrate Job, because creating that Job records the new
	// image. If the recorded image stopped advancing, migrate would re-run, with
	// a drain, on every reconcile.
	clear(jobsCreated)
	superset.Spec.Image.Tag = "6.0.1-py312"
	driveLifecycleToCompletion(t, r, c, superset, expected...)
	assert.Equal(t, 1, jobsCreated["test-migrate"], "migrate Jobs created for the same-release change")
	assert.Equal(t, "apache/superset:6.0.1-py312", superset.Status.Lifecycle.Migrate.Image)

	settled := maps.Clone(jobsCreated)
	for range 3 {
		res, err := r.reconcileLifecycle(context.Background(), superset, "config-checksum", nil, "sa")
		require.NoError(t, err)
		require.True(t, res.Complete, "expected the lifecycle to stay complete, got %#v", res)
	}
	assert.Equal(t, settled, jobsCreated, "no task should re-run once the lifecycle settles")
}

// driveLifecycleToCompletion reconciles, marking each task Job in taskTypes
// succeeded as it appears, until the lifecycle reports Complete. The loop is
// bounded so a checksum that never settles fails the test instead of hanging.
func driveLifecycleToCompletion(t *testing.T, r *SupersetReconciler, c client.Client, superset *supersetv1alpha1.Superset, taskTypes ...string) {
	t.Helper()
	for range 20 {
		res, err := r.reconcileLifecycle(context.Background(), superset, "config-checksum", nil, "sa")
		require.NoError(t, err)
		require.False(t, res.TerminalFailure, "unexpected terminal failure: %#v", superset.Status)
		if res.Complete {
			return
		}
		for _, taskType := range taskTypes {
			job, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskType))
			require.NoError(t, err)
			if job != nil && !jobComplete(job) {
				markJobSucceeded(t, c, job)
			}
		}
	}
	t.Fatalf("lifecycle did not complete within iteration budget; status=%#v", superset.Status)
}

// TestLifecyclePipeline_ImageChangeReRunsMigrateOnlyForNewRelease drives the
// default migrate → init pipeline through image changes. A build variant of
// the same release re-runs init but keeps the completed migrate; a new
// release re-runs migrate. Seed and rotate are left out because they hash the
// full image and would re-run migrate through the cascade on any change.
func TestLifecyclePipeline_ImageChangeReRunsMigrateOnlyForNewRelease(t *testing.T) {
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.0"},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		WithStatusSubresource(&supersetv1alpha1.Superset{}).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}
	runToCompletion := func(t *testing.T) {
		t.Helper()
		driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate, taskTypeInit)
	}

	runToCompletion(t)
	require.Equal(t, "apache/superset:6.0.0", superset.Status.Lifecycle.Migrate.Image)
	migrateChecksum := superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate]

	t.Run("same release keeps migrate and re-runs init", func(t *testing.T) {
		superset.Spec.Image.Tag = "6.0.0-py312"
		runToCompletion(t)
		assert.Equal(t, "apache/superset:6.0.0", superset.Status.Lifecycle.Migrate.Image)
		assert.Equal(t, migrateChecksum, superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate])
		assert.Equal(t, "apache/superset:6.0.0-py312", superset.Status.Lifecycle.Init.Image)
		assert.Equal(t, "apache/superset:6.0.0-py312", superset.Status.LastLifecycleImage)
	})

	t.Run("new release re-runs migrate", func(t *testing.T) {
		superset.Spec.Image.Tag = "6.0.1rc1"
		runToCompletion(t)
		assert.Equal(t, "apache/superset:6.0.1rc1", superset.Status.Lifecycle.Migrate.Image)
		assert.NotEqual(t, migrateChecksum, superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate])
		assert.Equal(t, "apache/superset:6.0.1rc1", superset.Status.Lifecycle.Init.Image)
	})
}

// TestLifecyclePipeline_SupervisedSameReleaseWithInitDisabled checks that a
// same-release image change with init disabled needs approval once, completes
// without re-running migrate, and isn't gated again on the next reconcile.
func TestLifecyclePipeline_SupervisedSameReleaseWithInitDisabled(t *testing.T) {
	scheme := testScheme(t)
	ctx := context.Background()
	mode := supersetv1alpha1.UpgradeModeSupervised
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.0"},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				UpgradeMode: &mode,
				Init:        &supersetv1alpha1.InitTaskSpec{Disabled: new(true)},
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		WithStatusSubresource(&supersetv1alpha1.Superset{}).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}

	driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate)
	migrateChecksum := superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate]

	superset.Spec.Image.Tag = "6.0.0-py312"
	res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	require.False(t, res.Complete)
	require.EqualValues(t, "AwaitingApproval", superset.Status.Phase)

	superset.Annotations = map[string]string{annotationApproveUpgrade: superset.Status.Lifecycle.Upgrade.ApprovalToken}
	res, err = r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	require.True(t, res.Complete)
	assert.Equal(t, migrateChecksum, superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate], "migrate must not re-run")

	delete(superset.Annotations, annotationApproveUpgrade)
	res, err = r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	assert.True(t, res.Complete, "the approved change must not be gated again")
}

// TestLifecyclePipeline_BlockedDowngradeAfterMigrateCompletesButInitFails
// covers an upgrade that migrates the database to a newer release but fails
// in init. LastLifecycleImage only advances when the lifecycle settles, so it
// still names the old release while the schema already belongs to the new
// one. Pinning the image back to the old release is then a downgrade of the
// database, and versionPolicy Block must gate it, comparing against the
// completed migrate's image rather than LastLifecycleImage.
func TestLifecyclePipeline_BlockedDowngradeAfterMigrateCompletesButInitFails(t *testing.T) {
	scheme := testScheme(t)
	ctx := context.Background()
	policy := supersetv1alpha1.VersionPolicyBlock
	maxRetries := int32(1)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.0"},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				VersionPolicy: &policy,
				Init:          &supersetv1alpha1.InitTaskSpec{MaxRetries: &maxRetries},
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		WithStatusSubresource(&supersetv1alpha1.Superset{}).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}

	driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate, taskTypeInit)

	// Upgrade to 6.1.0: migrate succeeds, init fails for good.
	superset.Spec.Image.Tag = "6.1.0"
	failed := false
	for range 20 {
		res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
		require.NoError(t, err)
		if res.TerminalFailure {
			failed = true
			break
		}
		migrateJob, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskTypeMigrate))
		require.NoError(t, err)
		if migrateJob != nil && !jobComplete(migrateJob) {
			markJobSucceeded(t, c, migrateJob)
		}
		initJob, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskTypeInit))
		require.NoError(t, err)
		if initJob != nil && !jobComplete(initJob) && !jobFailed(initJob) {
			markJobFailed(t, c, initJob)
		}
	}
	require.True(t, failed, "expected init on 6.1.0 to fail permanently")
	require.EqualValues(t, "Complete", superset.Status.Lifecycle.Migrate.State)
	require.Equal(t, "apache/superset:6.1.0", superset.Status.Lifecycle.Migrate.Image)
	require.EqualValues(t, "Failed", superset.Status.Lifecycle.Init.State)
	require.Equal(t, "apache/superset:6.0.0", superset.Status.LastLifecycleImage)

	// Pinning back to 6.0.0 downgrades the already-migrated database.
	superset.Spec.Image.Tag = "6.0.0"
	res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	assert.False(t, res.Complete, "expected the downgrade to wait for approval")
	assert.EqualValues(t, "AwaitingApproval", superset.Status.Phase)
	assert.True(t, hasConditionReason(superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, "DowngradeAwaitingApproval"))
	require.NotNil(t, superset.Status.Lifecycle.Upgrade)
	assert.EqualValues(t, "Downgrade", superset.Status.Lifecycle.Upgrade.Direction)
	assert.Equal(t, "6.1.0", superset.Status.Lifecycle.Upgrade.FromTag)
	assert.Equal(t, "6.0.0", superset.Status.Lifecycle.Upgrade.ToTag)
	assert.Equal(t, "apache/superset:6.1.0", superset.Status.Lifecycle.Migrate.Image, "migrate must not run before approval")

	// Approving releases the downgrade. Migrate and init re-run on 6.0.0, and
	// the downgrade context stays recorded until the lifecycle settles.
	superset.Annotations = map[string]string{annotationApproveUpgrade: superset.Status.Lifecycle.Upgrade.ApprovalToken}
	completed := false
	for range 20 {
		res, err = r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
		require.NoError(t, err)
		require.False(t, res.TerminalFailure, "unexpected terminal failure: %#v", superset.Status)
		if res.Complete {
			completed = true
			break
		}
		require.NotNil(t, superset.Status.Lifecycle.Upgrade, "the downgrade context must be kept while it runs")
		assert.EqualValues(t, "Downgrade", superset.Status.Lifecycle.Upgrade.Direction)
		assert.EqualValues(t, "Upgrading", superset.Status.Phase)
		for _, taskType := range []string{taskTypeMigrate, taskTypeInit} {
			job, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskType))
			require.NoError(t, err)
			if job != nil && !jobComplete(job) && !jobFailed(job) {
				markJobSucceeded(t, c, job)
			}
		}
	}
	require.True(t, completed, "expected the approved downgrade to complete; status=%#v", superset.Status)
	assert.EqualValues(t, "Complete", superset.Status.Lifecycle.Migrate.State)
	assert.Equal(t, "apache/superset:6.0.0", superset.Status.Lifecycle.Migrate.Image, "migrate re-runs on the older release")
	assert.EqualValues(t, "Complete", superset.Status.Lifecycle.Init.State)
	assert.Equal(t, "apache/superset:6.0.0", superset.Status.LastLifecycleImage)
	assert.Nil(t, superset.Status.Lifecycle.Upgrade, "settling clears the downgrade context")
	assert.True(t, hasConditionReason(superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, "LifecycleComplete"))

	// Once the parent clears the approval annotation, the settled downgrade
	// isn't gated again.
	delete(superset.Annotations, annotationApproveUpgrade)
	res, err = r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	assert.True(t, res.Complete, "the settled downgrade must not be gated again")
}

// TestLifecyclePipeline_ChangeAfterFailedInitNeedsOneApproval covers a new
// image change made after an upgrade migrated the database but failed in
// init. The change is compared against the completed migrate's image, and
// running it resets migrate, so the comparison must stay on the image the
// change was first compared from. Otherwise it falls back to
// LastLifecycleImage, the approval token changes, and the approved change is
// gated a second time mid-run with components already drained.
func TestLifecyclePipeline_ChangeAfterFailedInitNeedsOneApproval(t *testing.T) {
	tests := []struct {
		name                    string
		mode                    supersetv1alpha1.UpgradeMode
		policy                  supersetv1alpha1.VersionPolicy
		settled, failed, target string
		wantReason, wantFromTag string
		wantDowngradeDetected   int
	}{
		{
			name: "supervised upgrade", mode: "Supervised", policy: "Allow",
			settled: "6.0.0", failed: "6.1.0", target: "6.1.1",
			wantReason: "AwaitingApproval", wantFromTag: "6.1.0",
		},
		{
			name: "blocked downgrade", mode: "Automatic", policy: "Block",
			settled: "6.2.0", failed: "6.3.0", target: "6.1.0",
			wantReason: "DowngradeAwaitingApproval", wantFromTag: "6.3.0",
		},
		{
			name: "warned downgrade", mode: "Automatic", policy: "Warn",
			settled: "6.2.0", failed: "6.3.0", target: "6.1.0",
			wantFromTag: "6.3.0", wantDowngradeDetected: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := testScheme(t)
			ctx := context.Background()
			maxRetries := int32(1)
			superset := &supersetv1alpha1.Superset{
				Name: "test", Namespace: "default", UID: "uid-1",
				Spec: supersetv1alpha1.SupersetSpec{
					Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: tt.settled},
					Lifecycle: &supersetv1alpha1.LifecycleSpec{
						UpgradeMode:   &tt.mode,
						VersionPolicy: &tt.policy,
						Init:          &supersetv1alpha1.InitTaskSpec{MaxRetries: &maxRetries},
					},
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(superset).
				WithStatusSubresource(&supersetv1alpha1.Superset{}).
				Build()
			recorder := events.NewFakeRecorder(100)
			r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

			driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate, taskTypeInit)
			runUntilInitFails(t, r, c, superset, tt.failed)
			drainEvents(recorder)

			superset.Spec.Image.Tag = tt.target
			res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
			require.NoError(t, err)
			require.NotNil(t, superset.Status.Lifecycle.Upgrade)
			assert.Equal(t, tt.wantFromTag, superset.Status.Lifecycle.Upgrade.FromTag)
			token := superset.Status.Lifecycle.Upgrade.ApprovalToken
			if tt.wantReason != "" {
				require.False(t, res.Complete, "expected the change to wait for approval")
				require.True(t, hasConditionReason(superset.Status.Conditions,
					supersetv1alpha1.ConditionTypeLifecycleComplete, tt.wantReason))
				superset.Annotations = map[string]string{annotationApproveUpgrade: token}
			}

			// From here the change runs to completion without asking again.
			completed := false
			for range 20 {
				res, err = r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
				require.NoError(t, err)
				require.False(t, res.TerminalFailure, "unexpected terminal failure: %#v", superset.Status)
				if res.Complete {
					completed = true
					break
				}
				require.NotEqualValues(t, "AwaitingApproval", superset.Status.Phase,
					"the change was gated again: %#v", superset.Status.Lifecycle.Upgrade)
				require.Equal(t, token, superset.Status.Lifecycle.Upgrade.ApprovalToken,
					"the change's approval token must not change while it runs")
				for _, taskType := range []string{taskTypeMigrate, taskTypeInit} {
					job, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskType))
					require.NoError(t, err)
					if job != nil && !jobComplete(job) && !jobFailed(job) {
						markJobSucceeded(t, c, job)
					}
				}
			}
			require.True(t, completed, "expected the change to complete; status=%#v", superset.Status)
			assert.Equal(t, "apache/superset:"+tt.target, superset.Status.LastLifecycleImage)
			assert.Nil(t, superset.Status.Lifecycle.Upgrade, "settling clears the upgrade context")
			assert.Equal(t, tt.wantDowngradeDetected, countEvents(recorder, "DowngradeDetected"))
		})
	}
}

// runUntilInitFails moves the image to tag and reconciles until migrate
// succeeds and init then fails for good, approving the change if it's gated.
func runUntilInitFails(t *testing.T, r *SupersetReconciler, c client.Client, superset *supersetv1alpha1.Superset, tag string) {
	t.Helper()
	ctx := context.Background()
	superset.Spec.Image.Tag = tag
	for range 20 {
		res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
		require.NoError(t, err)
		if res.TerminalFailure {
			require.EqualValues(t, "Complete", superset.Status.Lifecycle.Migrate.State)
			require.EqualValues(t, "Failed", superset.Status.Lifecycle.Init.State)
			return
		}
		if superset.Status.Phase == supersetv1alpha1.SupersetPhaseAwaitingApproval {
			superset.Annotations = map[string]string{
				annotationApproveUpgrade: superset.Status.Lifecycle.Upgrade.ApprovalToken,
			}
			continue
		}
		migrateJob, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskTypeMigrate))
		require.NoError(t, err)
		if migrateJob != nil && !jobComplete(migrateJob) {
			markJobSucceeded(t, c, migrateJob)
		}
		initJob, err := getTaskJob(t, c, superset.Namespace, taskJobName(superset.Name, taskTypeInit))
		require.NoError(t, err)
		if initJob != nil && !jobComplete(initJob) && !jobFailed(initJob) {
			markJobFailed(t, c, initJob)
		}
	}
	t.Fatalf("expected init on %s to fail permanently; status=%#v", tag, superset.Status)
}

// drainEvents discards every event recorded so far.
func drainEvents(recorder *events.FakeRecorder) {
	for {
		select {
		case <-recorder.Events:
		default:
			return
		}
	}
}

// countEvents drains the recorder and counts the events that contain want.
func countEvents(recorder *events.FakeRecorder, want string) int {
	n := 0
	for {
		select {
		case event := <-recorder.Events:
			if strings.Contains(event, want) {
				n++
			}
		default:
			return n
		}
	}
}

// TestLifecyclePipeline_FailedMigrateReRunsOnSameReleaseVariant covers a
// migrate that failed permanently on one build of a release, such as a lean
// image without database drivers. Switching to another build of the same
// release must re-run migrate: only a completed migrate is reused for a
// same-release change, so the failed run's checksum is never matched.
//
// While the failed Job exists, its pod spec differs from the new image's and
// that alone retries the task. Once the Job is gone (deleted by hand or by
// Job retention), the checksum is the only signal left.
func TestLifecyclePipeline_FailedMigrateReRunsOnSameReleaseVariant(t *testing.T) {
	for _, tt := range []struct {
		name            string
		deleteFailedJob bool
	}{
		{name: "failed job still present"},
		{name: "failed job deleted", deleteFailedJob: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := testScheme(t)
			maxRetries := int32(1)
			superset := &supersetv1alpha1.Superset{
				Name: "test", Namespace: "default", UID: "uid-1",
				Spec: supersetv1alpha1.SupersetSpec{
					Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "5.0.0"},
					Lifecycle: &supersetv1alpha1.LifecycleSpec{
						Migrate: &supersetv1alpha1.MigrateTaskSpec{MaxRetries: &maxRetries},
					},
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(superset).
				WithStatusSubresource(&supersetv1alpha1.Superset{}).
				Build()
			r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}
			ctx := context.Background()
			migrateJobName := taskJobName(superset.Name, taskTypeMigrate)

			driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate, taskTypeInit)

			// Upgrade to a lean build of a new release; its migrate fails for good.
			superset.Spec.Image.Tag = "6.0.0-lean"
			failed := false
			for range 20 {
				res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
				require.NoError(t, err)
				if res.TerminalFailure {
					failed = true
					break
				}
				job, err := getTaskJob(t, c, superset.Namespace, migrateJobName)
				require.NoError(t, err)
				if job != nil && !jobComplete(job) && !jobFailed(job) {
					markJobFailed(t, c, job)
				}
			}
			require.True(t, failed, "expected migrate on the lean image to fail permanently")
			require.EqualValues(t, "Failed", superset.Status.Lifecycle.Migrate.State)
			require.Equal(t, "apache/superset:6.0.0-lean", superset.Status.Lifecycle.Migrate.Image)

			if tt.deleteFailedJob {
				job, err := getTaskJob(t, c, superset.Namespace, migrateJobName)
				require.NoError(t, err)
				require.NotNil(t, job)
				require.NoError(t, c.Delete(ctx, job))
			}

			// The -dev build of the same release re-runs migrate and completes.
			superset.Spec.Image.Tag = "6.0.0-dev"
			driveLifecycleToCompletion(t, r, c, superset, taskTypeMigrate, taskTypeInit)
			assert.EqualValues(t, "Complete", superset.Status.Lifecycle.Migrate.State)
			assert.Equal(t, "apache/superset:6.0.0-dev", superset.Status.Lifecycle.Migrate.Image)
			assert.Equal(t, "apache/superset:6.0.0-dev", superset.Status.LastLifecycleImage)
		})
	}
}

func TestLifecyclePipeline_LogLevelAppliesOnTriggeredRerun(t *testing.T) {
	scheme := testScheme(t)
	initialLevel := supersetv1alpha1.LogLevelInfo
	updatedLevel := supersetv1alpha1.LogLevelDebug
	initialTrigger := "first"
	updatedTrigger := "second"
	disabled := true

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Image:         supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
			SecretKeyFrom: &corev1.SecretKeySelector{Name: "app-secret", Key: "secret-key"},
			LogLevel:      &initialLevel,
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				Migrate: &supersetv1alpha1.MigrateTaskSpec{Trigger: &initialTrigger},
				Init:    &supersetv1alpha1.InitTaskSpec{Disabled: &disabled},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		WithStatusSubresource(&supersetv1alpha1.Superset{}).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(20)}
	ctx := context.Background()
	envValue := func(envs []corev1.EnvVar, name string) string {
		for _, env := range envs {
			if env.Name == name {
				return env.Value
			}
		}
		return ""
	}

	reconcileLifecycleWithoutFailure(t, r, ctx, superset)

	job, err := getTaskJob(t, c, "default", "test-migrate")
	require.NoError(t, err)
	require.NotNil(t, job)

	superset.Spec.LogLevel = &updatedLevel
	require.NoError(t, c.Update(ctx, superset))
	reconcileLifecycleWithoutFailure(t, r, ctx, superset)

	runningJob, err := getTaskJob(t, c, "default", "test-migrate")
	require.NoError(t, err)
	require.NotNil(t, runningJob)

	assert.Equal(t, job.Name, runningJob.Name)
	assert.Equal(t, "INFO", envValue(runningJob.Spec.Template.Spec.Containers[0].Env, "SUPERSET_OPERATOR__LOG_LEVEL"))

	markJobSucceeded(t, c, job)
	reconcileLifecycleWithoutFailure(t, r, ctx, superset)
	require.Equal(t, supersetv1alpha1.TaskStateComplete, superset.Status.Lifecycle.Migrate.State)

	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "test", Namespace: "default"}, superset))
	superset.Spec.Lifecycle.Migrate.Trigger = &updatedTrigger
	require.NoError(t, c.Update(ctx, superset))
	reconcileLifecycleWithoutFailure(t, r, ctx, superset)

	// The first reconcile resets stale status; the next creates the replacement.
	reconcileLifecycleWithoutFailure(t, r, ctx, superset)
	job, err = getTaskJob(t, c, "default", "test-migrate")
	require.NoError(t, err)
	require.NotNil(t, job)

	assert.Equal(t, "DEBUG", envValue(job.Spec.Template.Spec.Containers[0].Env, "SUPERSET_OPERATOR__LOG_LEVEL"))
}

func taskJobName(parent, taskType string) string {
	switch taskType {
	case taskTypeSeed:
		return parent + "-seed"
	case taskTypeMigrate:
		return parent + "-migrate"
	case taskTypeRotate:
		return parent + "-rotate"
	case taskTypeInit:
		return parent + "-init"
	}
	return ""
}

func getTaskJob(t *testing.T, c client.Client, namespace, name string) (*batchv1.Job, error) {
	t.Helper()
	job := &batchv1.Job{}
	err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: namespace}, job)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return job, nil
}

func reconcileLifecycleWithoutFailure(t *testing.T, r *SupersetReconciler, ctx context.Context, superset *supersetv1alpha1.Superset) {
	t.Helper()
	res, err := r.reconcileLifecycle(ctx, superset, "config-checksum", nil, "sa")
	require.NoError(t, err)
	require.False(t, res.TerminalFailure)
}

func markJobSucceeded(t *testing.T, c client.Client, job *batchv1.Job) {
	t.Helper()
	now := metav1.Now()
	job.Status.Succeeded = 1
	job.Status.StartTime = &now
	job.Status.Conditions = []batchv1.JobCondition{{
		Type:               batchv1.JobComplete,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: now,
	}}
	if err := c.Status().Update(context.Background(), job); err != nil {
		t.Fatalf("marking %s job succeeded: %v", job.Name, err)
	}
}

func markJobFailed(t *testing.T, c client.Client, job *batchv1.Job) {
	t.Helper()
	now := metav1.Now()
	job.Status.Failed = 1
	job.Status.StartTime = &now
	job.Status.Conditions = []batchv1.JobCondition{{
		Type:               batchv1.JobFailed,
		Status:             corev1.ConditionTrue,
		Reason:             "BackoffLimitExceeded",
		Message:            "Job has reached the specified backoff limit",
		LastTransitionTime: now,
	}}
	if err := c.Status().Update(context.Background(), job); err != nil {
		t.Fatalf("marking %s job failed: %v", job.Name, err)
	}
}

func TestClearUpgradeApprovalAnnotation(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)

	t.Run("no annotations is a no-op", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{
			Name: "test", Namespace: "default",
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		assert.NoError(t, r.clearUpgradeApprovalAnnotation(ctx, superset))
	})

	t.Run("annotation present is removed via patch", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{
			Name:      "test",
			Namespace: "default",
			Annotations: map[string]string{
				annotationApproveUpgrade: "token-123",
				"keep":                   "me",
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

		require.NoError(t, r.clearUpgradeApprovalAnnotation(ctx, superset))

		got := &supersetv1alpha1.Superset{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "test", Namespace: "default"}, got))
		_, present := got.Annotations["superset.apache.org/approve-upgrade"]
		assert.False(t, present, "approval annotation should be removed")
		assert.Equal(t, "me", got.Annotations["keep"], "other annotations are preserved")
	})

	t.Run("different annotations present, no approval key is a no-op", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{
			Name: "test", Namespace: "default",
			Annotations: map[string]string{"other": "v"},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		assert.NoError(t, r.clearUpgradeApprovalAnnotation(ctx, superset))
	})
}

func TestDeleteLifecycleTaskResources(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{
				Migrate:                &supersetv1alpha1.TaskRefStatus{State: supersetv1alpha1.TaskStateComplete},
				LastCompletedChecksums: map[string]string{taskTypeMigrate: "sum"},
			},
		},
	}
	taskName := "test" + suffixMigrate
	job := &batchv1.Job{
		Name:      taskName,
		Namespace: "default",
		Labels:    map[string]string{labelInitTask: taskName, labelInitInstance: "test"}}
	cm := &corev1.ConfigMap{Name: "test-migrate-config", Namespace: "default"}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset, job, cm).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	require.NoError(t, r.deleteLifecycleTaskResources(ctx, superset, taskTypeMigrate, suffixMigrate))

	// Status slot cleared.
	assert.Nil(t, superset.Status.Lifecycle.Migrate)
	_, present := superset.Status.Lifecycle.LastCompletedChecksums[taskTypeMigrate]
	assert.False(t, present, "completed checksum entry should be deleted")
}

func TestFinalizeLifecycle(t *testing.T) {
	t.Run("with components enters Restoring", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{
			Spec: supersetv1alpha1.SupersetSpec{WebServer: &supersetv1alpha1.WebServerComponentSpec{}},
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{
				Upgrade: &supersetv1alpha1.UpgradeContext{FromTag: "1", ToTag: "2"},
			}},
		}
		r := &SupersetReconciler{Recorder: events.NewFakeRecorder(10)}
		r.finalizeLifecycle(superset, "apache/superset:2")
		assert.EqualValues(t, "Restoring", superset.Status.Lifecycle.Phase)
		assert.Equal(t, "apache/superset:2", superset.Status.LastLifecycleImage)
		assert.Nil(t, superset.Status.Lifecycle.Upgrade, "settle clears the upgrade context")
		assert.True(t, hasConditionReason(superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, "LifecycleComplete"))
	})

	t.Run("without components enters Complete", func(t *testing.T) {
		superset := &supersetv1alpha1.Superset{
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}
		r := &SupersetReconciler{Recorder: events.NewFakeRecorder(10)}
		r.finalizeLifecycle(superset, "apache/superset:2")
		assert.EqualValues(t, "Complete", superset.Status.Lifecycle.Phase)
	})
}

func TestCheckUpgradeGates(t *testing.T) {
	ctx := context.Background()
	r := &SupersetReconciler{Recorder: events.NewFakeRecorder(10)}

	t.Run("no image change is not gated", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}}}
		gated := r.checkUpgradeGates(ctx, s, false, "apache/superset:1", "apache/superset:1")
		assert.False(t, gated)
	})

	t.Run("first install (empty lastImage) is not gated", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}}}
		gated := r.checkUpgradeGates(ctx, s, true, "", "apache/superset:1")
		assert.False(t, gated)
	})

	t.Run("supervised upgrade awaits approval", func(t *testing.T) {
		mode := supersetv1alpha1.UpgradeModeSupervised
		s := &supersetv1alpha1.Superset{
			Name: "test",
			Spec: supersetv1alpha1.SupersetSpec{
				Lifecycle: &supersetv1alpha1.LifecycleSpec{UpgradeMode: &mode},
			},
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}
		gated := r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.0.0")
		assert.True(t, gated)
		assert.EqualValues(t, "AwaitingApproval", s.Status.Lifecycle.Phase)
		assert.EqualValues(t, "AwaitingApproval", s.Status.Phase)
	})

	t.Run("supervised upgrade emits one AwaitingApproval event", func(t *testing.T) {
		mode := supersetv1alpha1.UpgradeModeSupervised
		recorder := events.NewFakeRecorder(10)
		r := &SupersetReconciler{Recorder: recorder}
		s := &supersetv1alpha1.Superset{
			Name: "test",
			Spec: supersetv1alpha1.SupersetSpec{
				Lifecycle: &supersetv1alpha1.LifecycleSpec{UpgradeMode: &mode},
			},
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}

		assert.True(t, r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.0.0"))
		assertNextEventContains(t, recorder,
			"Normal AwaitingApproval Upgrade from 2.0.0 to 3.0.0 detected. Approve with: kubectl annotate superset test "+
				annotationApproveUpgrade+"="+s.Status.Lifecycle.Upgrade.ApprovalToken)

		assert.True(t, r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.0.0"))
		assertNoEvents(t, recorder)
	})

	t.Run("supervised upgrade retargeted mid-wait emits a new AwaitingApproval event", func(t *testing.T) {
		mode := supersetv1alpha1.UpgradeModeSupervised
		recorder := events.NewFakeRecorder(10)
		r := &SupersetReconciler{Recorder: recorder}
		s := &supersetv1alpha1.Superset{
			Name: "test",
			Spec: supersetv1alpha1.SupersetSpec{
				Lifecycle: &supersetv1alpha1.LifecycleSpec{UpgradeMode: &mode},
			},
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}

		assert.True(t, r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.0.0"))
		oldToken := s.Status.Lifecycle.Upgrade.ApprovalToken
		assertNextEventContains(t, recorder, "Normal AwaitingApproval Upgrade from 2.0.0 to 3.0.0 detected.")

		assert.True(t, r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.1.0"))
		newToken := s.Status.Lifecycle.Upgrade.ApprovalToken
		assert.NotEqual(t, oldToken, newToken)
		assertNextEventContains(t, recorder,
			"Normal AwaitingApproval Upgrade from 2.0.0 to 3.1.0 detected. Approve with: kubectl annotate superset test "+
				annotationApproveUpgrade+"="+newToken)

		assert.True(t, r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.1.0"))
		assertNoEvents(t, recorder)
	})

	t.Run("automatic upgrade proceeds past the gate", func(t *testing.T) {
		s := &supersetv1alpha1.Superset{
			Name:   "test",
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}
		gated := r.checkUpgradeGates(ctx, s, true, "apache/superset:2.0.0", "apache/superset:3.0.0")
		assert.False(t, gated)
		// Upgrade context recorded for the in-flight upgrade.
		require.NotNil(t, s.Status.Lifecycle.Upgrade)
		assert.Equal(t, "2.0.0", s.Status.Lifecycle.Upgrade.FromTag)
		assert.Equal(t, "3.0.0", s.Status.Lifecycle.Upgrade.ToTag)
		assert.EqualValues(t, "Upgrade", s.Status.Lifecycle.Upgrade.Direction)
	})
}

func TestCheckUpgradeGates_VersionPolicy(t *testing.T) {
	ctx := context.Background()
	const (
		v610 = "apache/superset:6.1.0"
		v600 = "apache/superset:6.0.0"
		sha  = "apache/superset:7a46732"
	)
	newSuperset := func(policy supersetv1alpha1.VersionPolicy) *supersetv1alpha1.Superset {
		return &supersetv1alpha1.Superset{
			Name: "test",
			Spec: supersetv1alpha1.SupersetSpec{
				Lifecycle: &supersetv1alpha1.LifecycleSpec{VersionPolicy: &policy},
			},
			Status: supersetv1alpha1.SupersetStatus{Lifecycle: &supersetv1alpha1.LifecycleStatus{}},
		}
	}

	tests := []struct {
		name          string
		policy        supersetv1alpha1.VersionPolicy
		from, to      string
		wantGated     bool
		wantDirection string
		wantEvent     string
	}{
		{"allow downgrade proceeds silently", supersetv1alpha1.VersionPolicyAllow, v610, v600, false, "Downgrade", ""},
		{"allow unknown proceeds silently", supersetv1alpha1.VersionPolicyAllow, v610, sha, false, "Unknown", ""},
		{"warn downgrade proceeds with event", supersetv1alpha1.VersionPolicyWarn, v610, v600, false, "Downgrade", "Warning DowngradeDetected"},
		{"warn upgrade proceeds silently", supersetv1alpha1.VersionPolicyWarn, v600, v610, false, "Upgrade", ""},
		{"warn unknown proceeds with event", supersetv1alpha1.VersionPolicyWarn, v610, sha, false, "Unknown", "Warning VersionComparisonSkipped"},
		{"block downgrade is gated with event", supersetv1alpha1.VersionPolicyBlock, v610, v600, true, "Downgrade", "Warning DowngradeAwaitingApproval Downgrade from 6.1.0 to 6.0.0 blocked"},
		{"block upgrade proceeds", supersetv1alpha1.VersionPolicyBlock, v600, v610, false, "Upgrade", ""},
		{"block same release proceeds", supersetv1alpha1.VersionPolicyBlock, v600, "apache/superset:6.0.0-py312", false, "Same", ""},
		{"block unknown proceeds with event", supersetv1alpha1.VersionPolicyBlock, v610, sha, false, "Unknown", "Warning VersionComparisonSkipped"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := events.NewFakeRecorder(10)
			r := &SupersetReconciler{Recorder: recorder}
			s := newSuperset(tt.policy)

			gated := r.checkUpgradeGates(ctx, s, true, tt.from, tt.to)
			assert.Equal(t, tt.wantGated, gated)
			require.NotNil(t, s.Status.Lifecycle.Upgrade)
			assert.EqualValues(t, tt.wantDirection, s.Status.Lifecycle.Upgrade.Direction)
			if tt.wantEvent == "" {
				assertNoEvents(t, recorder)
			} else {
				assertNextEventContains(t, recorder, tt.wantEvent)
			}

			// Events fire once per transition, not on every reconcile.
			r.checkUpgradeGates(ctx, s, true, tt.from, tt.to)
			assertNoEvents(t, recorder)
		})
	}

	t.Run("block downgrade waits for the recorded token, then proceeds", func(t *testing.T) {
		r := &SupersetReconciler{Recorder: events.NewFakeRecorder(10)}
		s := newSuperset(supersetv1alpha1.VersionPolicyBlock)

		require.True(t, r.checkUpgradeGates(ctx, s, true, v610, v600))
		assert.EqualValues(t, "AwaitingApproval", s.Status.Phase)
		assert.EqualValues(t, "AwaitingApproval", s.Status.Lifecycle.Phase)
		assert.True(t, hasConditionReason(s.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, "DowngradeAwaitingApproval"))
		cond := meta.FindStatusCondition(s.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete)
		require.NotNil(t, cond)
		assert.Contains(t, cond.Message, "restore a backup taken before the upgrade")
		assert.Contains(t, cond.Message, s.Status.Lifecycle.Upgrade.ApprovalToken)

		// Still gated without the annotation.
		assert.True(t, r.checkUpgradeGates(ctx, s, true, v610, v600))

		s.Annotations = map[string]string{annotationApproveUpgrade: s.Status.Lifecycle.Upgrade.ApprovalToken}
		assert.False(t, r.checkUpgradeGates(ctx, s, true, v610, v600))
	})

	// Setting the image back before a change runs leaves LastLifecycleImage
	// equal to the current image, so imageChanged is false.
	t.Run("reverting a blocked downgrade clears its upgrade context", func(t *testing.T) {
		r := &SupersetReconciler{Recorder: events.NewFakeRecorder(10)}
		s := newSuperset(supersetv1alpha1.VersionPolicyBlock)

		require.True(t, r.checkUpgradeGates(ctx, s, true, v610, v600))
		require.NotNil(t, s.Status.Lifecycle.Upgrade)

		assert.False(t, r.checkUpgradeGates(ctx, s, false, v610, v610))
		assert.Nil(t, s.Status.Lifecycle.Upgrade)
	})

	t.Run("retrying a reverted downgrade warns again", func(t *testing.T) {
		recorder := events.NewFakeRecorder(10)
		r := &SupersetReconciler{Recorder: recorder}
		s := newSuperset(supersetv1alpha1.VersionPolicyWarn)

		r.checkUpgradeGates(ctx, s, true, v610, v600)
		assertNextEventContains(t, recorder, "Warning DowngradeDetected")

		r.checkUpgradeGates(ctx, s, false, v610, v610)
		assertNoEvents(t, recorder)

		r.checkUpgradeGates(ctx, s, true, v610, v600)
		assertNextEventContains(t, recorder, "Warning DowngradeDetected")
	})
}
