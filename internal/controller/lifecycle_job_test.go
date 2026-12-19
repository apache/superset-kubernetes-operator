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
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

func TestReconcileLifecycleTaskJob_CheckpointsCompletionBeforeRetention(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
		},
	}
	job := lifecycleTaskJobForRetention("test-migrate", taskChecksum, batchv1.JobComplete)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, job).
		Build()
	recorder := events.NewFakeRecorder(10)
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	taskRef := &supersetv1alpha1.TaskRefStatus{MaxRetries: 3, Image: "apache/superset:latest"}
	flatSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
	}

	result, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef)
	if err != nil {
		t.Fatalf("reconcileLifecycleTaskJob: %v", err)
	}
	if result.Complete {
		t.Fatalf("expected checkpoint result before advancing pipeline, got %#v", result)
	}
	if taskRef.State != "Complete" || taskRef.CompletedChecksum != taskChecksum {
		t.Fatalf("expected completed status with checksum, got state=%q checksum=%q", taskRef.State, taskRef.CompletedChecksum)
	}
	assertNextEventContains(t, recorder, "Normal TaskCompleted Completed Migrate task job: test-migrate")
	assertNoEvents(t, recorder)
	if err := c.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, &batchv1.Job{}); err != nil {
		t.Fatalf("completed job should remain until status persistence cleanup: %v", err)
	}

	if err := r.cleanupTaskJobsByRetention(ctx, superset, "test-migrate", taskTypeMigrate); err != nil {
		t.Fatalf("cleanupTaskJobsByRetention: %v", err)
	}
	err = c.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, &batchv1.Job{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected completed job to be deleted after retention cleanup, got %v", err)
	}
}

func TestCleanupTaskJobsByRetention_DefaultKeepsFailedOnly(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	succeeded := lifecycleTaskJobForRetention("test-migrate-succeeded", "sha256:ok", batchv1.JobComplete)
	failed := lifecycleTaskJobForRetention("test-migrate-failed", "sha256:bad", batchv1.JobFailed)
	running := lifecycleTaskJobForRetention("test-migrate-running", "sha256:run", "")

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, succeeded, failed, running).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	if err := r.cleanupTaskJobsByRetention(ctx, superset, "test-migrate", taskTypeMigrate); err != nil {
		t.Fatalf("cleanupTaskJobsByRetention: %v", err)
	}

	if err := c.Get(ctx, types.NamespacedName{Name: succeeded.Name, Namespace: succeeded.Namespace}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected succeeded job to be deleted, got %v", err)
	}
	for _, job := range []*batchv1.Job{failed, running} {
		if err := c.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, &batchv1.Job{}); err != nil {
			t.Fatalf("expected job %s to remain: %v", job.Name, err)
		}
	}
}

func TestReconcileLifecycleTaskJob_DeterministicNameAvoidsDuplicateCreate(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	flatSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	taskRef := &supersetv1alpha1.TaskRefStatus{MaxRetries: 3}
	if _, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef); err != nil {
		t.Fatalf("first reconcileLifecycleTaskJob: %v", err)
	}
	taskRef = &supersetv1alpha1.TaskRefStatus{MaxRetries: 3}
	if _, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef); err != nil {
		t.Fatalf("second reconcileLifecycleTaskJob: %v", err)
	}

	jobs := &batchv1.JobList{}
	if err := c.List(ctx, jobs); err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("expected one deterministic job, got %d", len(jobs.Items))
	}
	if jobs.Items[0].Name != "test-migrate" {
		t.Fatalf("expected deterministic job name, got %q", jobs.Items[0].Name)
	}
	if jobs.Items[0].Spec.Completions == nil || *jobs.Items[0].Spec.Completions != 1 {
		t.Fatalf("expected explicit completions=1, got %#v", jobs.Items[0].Spec.Completions)
	}
	if jobs.Items[0].Spec.Parallelism == nil || *jobs.Items[0].Spec.Parallelism != 1 {
		t.Fatalf("expected explicit parallelism=1, got %#v", jobs.Items[0].Spec.Parallelism)
	}
}

// TestReconcileLifecycleTaskJob_ConcurrentCreateProducesOneJob locks in the
// invariant that two reconciles racing to create the same task Job converge to
// a single Kubernetes object — the deterministic name + IsAlreadyExists handler
// in reconcileLifecycleTaskJob (and the taskJobMatchesChecksum guard in
// lifecycle_job.go) make duplicate creation safe at the API layer. Each racer
// gets its own in-memory Superset copy because controller-runtime serializes
// reconciles per object key; the only shared state at risk is the apiserver,
// which the fake client models.
func TestReconcileLifecycleTaskJob_ConcurrentCreateProducesOneJob(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	flatSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(50)}

	const racers = 10
	start := make(chan struct{})
	errs := make([]error, racers)
	var wg sync.WaitGroup
	wg.Add(racers)
	for i := range racers {
		racerSuperset := superset.DeepCopy()
		go func() {
			defer wg.Done()
			<-start
			taskRef := &supersetv1alpha1.TaskRefStatus{MaxRetries: 3}
			_, errs[i] = r.reconcileLifecycleTaskJob(ctx, racerSuperset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef)
		}()
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("racer %d returned unexpected error: %v", i, err)
		}
	}

	jobs := &batchv1.JobList{}
	if err := c.List(ctx, jobs); err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("expected exactly one Job under concurrent creation, got %d", len(jobs.Items))
	}
	if jobs.Items[0].Annotations["superset.apache.org/config-checksum"] != taskChecksum {
		t.Fatalf("expected job checksum annotation %q, got %q", taskChecksum, jobs.Items[0].Annotations["superset.apache.org/config-checksum"])
	}
}

// TestReconcileLifecycleTaskJob_ForeignOwnedJobIsNotDeleted verifies that a Job
// at a managed task name controller-owned by a foreign owner (e.g. a
// CronJob-owned {cr}-init Job) is never deleted or read as this CR's task state.
// Instead the task blocks with a TaskNameCollision condition.
func TestReconcileLifecycleTaskJob_ForeignOwnedJobIsNotDeleted(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	// A completed, foreign-owned Job at the derived task name, with no operator
	// config-checksum annotation (as a real foreign Job would have).
	foreign := &batchv1.Job{
		Name:      "test-migrate",
		Namespace: "default",
		UID:       "foreign-job-uid",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "CronJob", Name: "nightly",
			UID: "cronjob-uid", Controller: new(true),
		}},
	}
	foreign.Status.Succeeded = 1
	foreign.Status.Conditions = []batchv1.JobCondition{{
		Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
	}}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset, foreign).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	flatSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "latest"},
	}
	taskRef := &supersetv1alpha1.TaskRefStatus{MaxRetries: 3}
	result, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef)
	if err != nil {
		t.Fatalf("reconcileLifecycleTaskJob: %v", err)
	}
	if result.Complete || result.TerminalFailure {
		t.Fatalf("expected a wait result on name collision, got %#v", result)
	}

	// The foreign Job must survive and must not be read as task state.
	if err := c.Get(ctx, types.NamespacedName{Name: "test-migrate", Namespace: "default"}, &batchv1.Job{}); err != nil {
		t.Fatalf("foreign Job must not be deleted: %v", err)
	}
	if taskRef.State == "Complete" {
		t.Fatalf("foreign Job status must not be attributed to this task; got state=%q", taskRef.State)
	}
	if !hasLifecycleConditionReason(superset, "TaskNameCollision") {
		t.Fatal("expected a TaskNameCollision condition on the Superset status")
	}
}

func TestReconcileLifecycleTaskJob_StaleStatusImageDoesNotDeleteMatchingJob(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"
	oldImage := "apache/superset:old"
	newImage := "apache/superset:new"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	flatSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "new"},
	}
	r := &SupersetReconciler{Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	job := r.buildLifecycleTaskJob(superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, defaultInitTimeout)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, job).
		Build()
	r.Client = c

	taskRef := &supersetv1alpha1.TaskRefStatus{
		State:      supersetv1alpha1.TaskStateRunning,
		MaxRetries: 3,
		Image:      oldImage,
	}
	result, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, flatSpec, taskChecksum, taskRef)
	if err != nil {
		t.Fatalf("reconcileLifecycleTaskJob: %v", err)
	}
	if result.Complete || result.RequeueAfter == 0 {
		t.Fatalf("expected running job wait result, got %#v", result)
	}
	if taskRef.Image != newImage {
		t.Fatalf("expected status image to be refreshed to %q, got %q", newImage, taskRef.Image)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, &batchv1.Job{}); err != nil {
		t.Fatalf("matching job should not be deleted because status image was stale: %v", err)
	}
	assertNoEvents(t, r.Recorder.(*events.FakeRecorder))
}

func TestReconcileLifecycleTaskJob_DeletesJobWhenActualImageDiffers(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	taskChecksum := "sha256:test"

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
	}
	oldSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "old"},
	}
	newSpec := &supersetv1alpha1.FlatComponentSpec{
		Image: supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "new"},
	}
	recorder := events.NewFakeRecorder(10)
	r := &SupersetReconciler{Scheme: scheme, Recorder: recorder}
	job := r.buildLifecycleTaskJob(superset, "test-migrate", taskTypeMigrate, oldSpec, taskChecksum, defaultInitTimeout)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, job).
		Build()
	r.Client = c

	taskRef := &supersetv1alpha1.TaskRefStatus{
		State:      supersetv1alpha1.TaskStateRunning,
		MaxRetries: 3,
		Image:      "apache/superset:old",
	}
	result, err := r.reconcileLifecycleTaskJob(ctx, superset, "test-migrate", taskTypeMigrate, newSpec, taskChecksum, taskRef)
	if err != nil {
		t.Fatalf("reconcileLifecycleTaskJob: %v", err)
	}
	if result.Complete || result.RequeueAfter == 0 {
		t.Fatalf("expected checkpoint/wait result after deleting stale job, got %#v", result)
	}
	err = c.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, &batchv1.Job{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale job to be deleted, got %v", err)
	}
	assertNextEventContains(t, recorder, "Normal TaskImageChanged Migrate image changed from apache/superset:old to apache/superset:new, re-running task")
}

func lifecycleTaskJobForRetention(name, checksum string, conditionType batchv1.JobConditionType) *batchv1.Job {
	job := &batchv1.Job{
		Name:      name,
		Namespace: "default",
		Labels: map[string]string{
			labelInitInstance:        "test-migrate",
			labelInitTask:            "migrate",
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentInit),
		},
		Annotations: map[string]string{
			common.AnnotationConfigChecksum: checksum,
		},
	}
	switch conditionType {
	case batchv1.JobComplete:
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:               batchv1.JobComplete,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
		}}
	case batchv1.JobFailed:
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:               batchv1.JobFailed,
			Status:             corev1.ConditionTrue,
			Reason:             "BackoffLimitExceeded",
			Message:            "Job failed",
			LastTransitionTime: metav1.Now(),
		}}
	}
	return job
}

func TestTruncateFailureMessage(t *testing.T) {
	t.Run("short message is unchanged", func(t *testing.T) {
		assert.Equal(t, "boom", truncateFailureMessage("boom"))
	})
	t.Run("message at the limit is unchanged", func(t *testing.T) {
		msg := strings.Repeat("x", maxTerminationMessageLen)
		assert.Equal(t, msg, truncateFailureMessage(msg))
	})
	t.Run("over-limit message is truncated with ellipsis", func(t *testing.T) {
		msg := strings.Repeat("x", maxTerminationMessageLen+10)
		got := truncateFailureMessage(msg)
		assert.Equal(t, strings.Repeat("x", maxTerminationMessageLen-len(truncationMarker))+"...", got)
		assert.Len(t, got, maxTerminationMessageLen)
	})
	t.Run("multi-byte runes are not split", func(t *testing.T) {
		// 252 one-byte chars put a 3-byte rune across the 253-byte cut point.
		msg := strings.Repeat("x", 252) + strings.Repeat("€", 10)
		got := truncateFailureMessage(msg)
		assert.True(t, utf8.ValidString(got), "truncated message must be valid UTF-8: %q", got)
		assert.Equal(t, strings.Repeat("x", 252)+"...", got)
	})
}

func TestJobFailureMessage(t *testing.T) {
	failed := func(reason, message string) *batchv1.Job {
		return &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  reason,
			Message: message,
		}}}}
	}

	t.Run("prefers the condition message", func(t *testing.T) {
		assert.Equal(t, "pods failed", jobFailureMessage(failed("BackoffLimitExceeded", "pods failed")))
	})
	t.Run("falls back to the reason when message empty", func(t *testing.T) {
		assert.Equal(t, "BackoffLimitExceeded", jobFailureMessage(failed("BackoffLimitExceeded", "")))
	})
	t.Run("default when failed condition has neither", func(t *testing.T) {
		assert.Equal(t, "Job failed", jobFailureMessage(failed("", "")))
	})
	t.Run("default when no failed condition present", func(t *testing.T) {
		job := &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		}}}}
		assert.Equal(t, "Job failed", jobFailureMessage(job))
	})
	t.Run("truncates long condition messages", func(t *testing.T) {
		long := strings.Repeat("x", maxTerminationMessageLen+5)
		got := jobFailureMessage(failed("BackoffLimitExceeded", long))
		assert.Len(t, got, maxTerminationMessageLen)
	})
	t.Run("redacts credentials in the condition message", func(t *testing.T) {
		got := jobFailureMessage(failed("BackoffLimitExceeded",
			"connection to postgresql://superset:hunter2@db:5432/superset failed"))
		assert.Equal(t, "connection to postgresql://superset:***@db:5432/superset failed", got)
	})
	t.Run("redacts before truncating so split credentials cannot leak", func(t *testing.T) {
		// The credential sits so that naive truncate-then-redact would cut it
		// mid-value, leaving a fragment that no longer matches the pattern.
		prefix := strings.Repeat("x", maxTerminationMessageLen-10)
		suffix := strings.Repeat("y", 50)
		got := jobFailureMessage(failed("BackoffLimitExceeded", prefix+" password=supersecretvalue "+suffix))
		assert.NotContains(t, got, "supersecret")
		assert.Len(t, got, maxTerminationMessageLen)
	})
}

func TestResetTaskStatusForRun(t *testing.T) {
	now := metav1.Now()
	taskRef := &supersetv1alpha1.TaskRefStatus{
		State:             supersetv1alpha1.TaskStateComplete,
		StartedAt:         &now,
		CompletedAt:       &now,
		Attempts:          2,
		MaxRetries:        1,
		NextAttemptAt:     &now,
		DesiredChecksum:   "old-desired",
		CompletedChecksum: "old-completed",
		Message:           "stale message",
		Conditions:        []metav1.Condition{{Type: "Ready"}},
	}

	resetTaskStatusForRun(taskRef, "new-checksum", 5)

	assert.EqualValues(t, "Pending", taskRef.State)
	assert.Nil(t, taskRef.StartedAt)
	assert.Nil(t, taskRef.CompletedAt)
	assert.Zero(t, taskRef.Attempts)
	assert.Equal(t, int32(5), taskRef.MaxRetries)
	assert.Nil(t, taskRef.NextAttemptAt)
	assert.Equal(t, "new-checksum", taskRef.DesiredChecksum)
	assert.Empty(t, taskRef.CompletedChecksum)
	assert.Empty(t, taskRef.Message)
	assert.Nil(t, taskRef.Conditions)
}

func TestJobComplete(t *testing.T) {
	t.Run("succeeded count marks complete", func(t *testing.T) {
		assert.True(t, jobComplete(&batchv1.Job{Status: batchv1.JobStatus{Succeeded: 1}}))
	})
	t.Run("complete condition marks complete", func(t *testing.T) {
		job := &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
		}}}}
		assert.True(t, jobComplete(job))
	})
	t.Run("complete condition that is false is not complete", func(t *testing.T) {
		job := &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobComplete, Status: corev1.ConditionFalse,
		}}}}
		assert.False(t, jobComplete(job))
	})
	t.Run("empty status is not complete", func(t *testing.T) {
		assert.False(t, jobComplete(&batchv1.Job{}))
	})
}

func TestJobConditionTransitionTime(t *testing.T) {
	transition := metav1.NewTime(metav1.Now().Add(-time.Hour))
	job := &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
		Type:               batchv1.JobComplete,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: transition,
	}}}}

	got := jobConditionTransitionTime(job, batchv1.JobComplete)
	if assert.NotNil(t, got) {
		assert.Equal(t, transition, *got)
	}
	assert.Nil(t, jobConditionTransitionTime(job, batchv1.JobFailed), "absent condition returns nil")

	falseCond := &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
		Type: batchv1.JobComplete, Status: corev1.ConditionFalse, LastTransitionTime: transition,
	}}}}
	assert.Nil(t, jobConditionTransitionTime(falseCond, batchv1.JobComplete), "false condition returns nil")
}

func TestLifecycleJobMainImage(t *testing.T) {
	t.Run("nil job returns empty", func(t *testing.T) {
		assert.Empty(t, lifecycleJobMainImage(nil))
	})
	t.Run("prefers the named superset container", func(t *testing.T) {
		job := &batchv1.Job{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "sidecar", Image: "sidecar:1"},
				{Name: common.Container, Image: "apache/superset:2"},
			},
		}}}}
		assert.Equal(t, "apache/superset:2", lifecycleJobMainImage(job))
	})
	t.Run("falls back to the first container", func(t *testing.T) {
		job := &batchv1.Job{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "other", Image: "first:1"}},
		}}}}
		assert.Equal(t, "first:1", lifecycleJobMainImage(job))
	})
	t.Run("empty containers returns empty", func(t *testing.T) {
		assert.Empty(t, lifecycleJobMainImage(&batchv1.Job{}))
	})
}

func TestTaskJobMatchesChecksum(t *testing.T) {
	r := &SupersetReconciler{}
	withChecksum := func(checksum string) *batchv1.Job {
		return &batchv1.Job{Annotations: map[string]string{
			common.AnnotationConfigChecksum: checksum,
		}}
	}

	t.Run("matching annotation matches", func(t *testing.T) {
		assert.True(t, r.taskJobMatchesChecksum(withChecksum("sha:1"), "sha:1"))
	})
	t.Run("mismatched annotation does not match", func(t *testing.T) {
		assert.False(t, r.taskJobMatchesChecksum(withChecksum("sha:1"), "sha:2"))
	})
	t.Run("unannotated in-flight job is treated as matching", func(t *testing.T) {
		assert.True(t, r.taskJobMatchesChecksum(&batchv1.Job{}, "sha:1"))
	})
	t.Run("unannotated completed job does not match", func(t *testing.T) {
		job := &batchv1.Job{Status: batchv1.JobStatus{Succeeded: 1}}
		assert.False(t, r.taskJobMatchesChecksum(job, "sha:1"))
	})
}

func TestJobAttemptDuration(t *testing.T) {
	base := time.Date(2026, 9, 24, 2, 0, 0, 0, time.UTC)
	at := func(d time.Duration) metav1.Time { return metav1.NewTime(base.Add(d)) }
	job := func(created metav1.Time, started *metav1.Time, cond batchv1.JobConditionType, end metav1.Time) *batchv1.Job {
		j := &batchv1.Job{}
		j.CreationTimestamp = created
		j.Status.StartTime = started
		if cond != "" {
			j.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue, LastTransitionTime: end}}
		}
		return j
	}
	start := at(2 * time.Second)

	assert.Equal(t, 90*time.Second+500*time.Millisecond,
		jobAttemptDuration(job(at(0), &start, batchv1.JobComplete, at(92*time.Second+500*time.Millisecond)), batchv1.JobComplete),
		"measured from the Job start time")
	assert.Equal(t, 30*time.Second,
		jobAttemptDuration(job(at(0), nil, batchv1.JobFailed, at(30*time.Second)), batchv1.JobFailed),
		"falls back to the creation time")
	assert.Zero(t, jobAttemptDuration(job(at(0), &start, "", at(0)), batchv1.JobComplete), "no terminal condition")
	assert.Zero(t, jobAttemptDuration(job(at(0), &start, batchv1.JobFailed, at(time.Minute)), batchv1.JobComplete),
		"only the requested condition counts")
	assert.Zero(t, jobAttemptDuration(job(at(0), &start, batchv1.JobComplete, at(time.Second)), batchv1.JobComplete),
		"inconsistent clocks never yield a negative duration")
}
