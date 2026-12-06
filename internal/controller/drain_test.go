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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

func TestDrainIfNeededEmitsStartedWhenPodsRemain(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	pod := &corev1.Pod{
		Name:      "test-web-server-abc",
		Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentWebServer),
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, pod).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	result, err := r.drainIfNeeded(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseUpgrading)
	if err != nil {
		t.Fatalf("drainIfNeeded: %v", err)
	}
	if result.Complete || result.RequeueAfter == 0 {
		t.Fatalf("expected drain wait result, got %#v", result)
	}
	if superset.Status.Lifecycle.Phase != "Draining" || superset.Status.Phase != "Upgrading" {
		t.Fatalf("expected draining phases, got lifecycle=%q phase=%q", superset.Status.Lifecycle.Phase, superset.Status.Phase)
	}
	assertNextEventContains(t, recorder, "Normal DrainingStarted Draining component workloads before lifecycle tasks")
}

func TestDrainIfNeededEmitsCompletedAfterWaitingForPods(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{Phase: supersetv1alpha1.LifecyclePhaseDraining},
			Conditions: []metav1.Condition{
				{
					Type:   supersetv1alpha1.ConditionTypeLifecycleComplete,
					Status: metav1.ConditionFalse,
					Reason: "Draining",
				},
			},
		},
	}
	maintenancePod := &corev1.Pod{
		Name:      "test-maintenance-page-abc",
		Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentMaintenancePage),
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, maintenancePod).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	result, err := r.drainIfNeeded(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("drainIfNeeded: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected completed drain result, got %#v", result)
	}
	if !hasLifecycleConditionReason(superset, "ComponentsDrained") {
		t.Fatalf("expected lifecycle condition reason ComponentsDrained, got %#v", superset.Status.Conditions)
	}
	assertNextEventContains(t, recorder, "Normal DrainingCompleted All component workloads drained; lifecycle tasks can proceed")
}

func TestDrainIfNeededSkipsWhenNoComponentHasDesiredReplicas(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)
	zero := int32(0)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{
				Replicas: &zero,
			},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	pod := &corev1.Pod{
		Name:      "test-web-server-abc",
		Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentWebServer),
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, pod).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	result, err := r.drainIfNeeded(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("drainIfNeeded: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected drain to be skipped, got %#v", result)
	}
	assertNoEvents(t, recorder)
}

func TestPrepareMaintenancePageSkipsWhenNoComponentHasDesiredReplicas(t *testing.T) {
	ctx := context.Background()
	zero := int32(0)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{
				Replicas: &zero,
			},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				MaintenancePage: &supersetv1alpha1.MaintenancePageSpec{},
			},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	r := &SupersetReconciler{}

	result, err := r.prepareMaintenancePage(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("prepareMaintenancePage: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected maintenance page to be skipped, got %#v", result)
	}
}

func TestPrepareMaintenancePageSkipsWhenWebServerHasNoDesiredReplicas(t *testing.T) {
	ctx := context.Background()
	zero := int32(0)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{
				Replicas: &zero,
			},
			CeleryWorker: &supersetv1alpha1.CeleryWorkerComponentSpec{},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				MaintenancePage: &supersetv1alpha1.MaintenancePageSpec{},
			},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	r := &SupersetReconciler{}

	result, err := r.prepareMaintenancePage(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("prepareMaintenancePage: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected maintenance page to be skipped, got %#v", result)
	}
}

func TestPrepareMaintenancePageSkipsInitialInstallWithoutWebServerWorkload(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "test-uid",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				MaintenancePage: &supersetv1alpha1.MaintenancePageSpec{},
			},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	result, err := r.prepareMaintenancePage(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("prepareMaintenancePage: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected maintenance page to be skipped on initial install, got %#v", result)
	}

	maintenanceDeployment := &appsv1.Deployment{}
	err = c.Get(ctx, client.ObjectKey{Namespace: "default", Name: maintenanceDeploymentName("test")}, maintenanceDeployment)
	if err == nil {
		t.Fatal("expected no maintenance Deployment on initial install")
	}
	assertNoEvents(t, recorder)
}

func TestPrepareMaintenancePageStartsWhenWebServerDeploymentExists(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)
	replicas := int32(1)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "test-uid",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				MaintenancePage: &supersetv1alpha1.MaintenancePageSpec{},
			},
		},
		Status: supersetv1alpha1.SupersetStatus{
			Lifecycle: &supersetv1alpha1.LifecycleStatus{},
		},
	}
	webDeployment := &appsv1.Deployment{
		Name:      "test-web-server",
		Namespace: "default",
		Spec:      appsv1.DeploymentSpec{Replicas: &replicas},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, webDeployment).
		Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: recorder}

	result, err := r.prepareMaintenancePage(ctx, superset, "cfg", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("prepareMaintenancePage: %v", err)
	}
	if result.Complete || result.RequeueAfter == 0 {
		t.Fatalf("expected maintenance page readiness wait, got %#v", result)
	}

	maintenanceDeployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: maintenanceDeploymentName("test")}, maintenanceDeployment); err != nil {
		t.Fatalf("expected maintenance Deployment to be created: %v", err)
	}
	assertNoEvents(t, recorder)
}

func TestDrainIfNeededSkipsWhenOnlyNonDrainInitWillRun(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)
	r := &SupersetReconciler{Recorder: recorder}

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "test-uid",
		Spec: supersetv1alpha1.SupersetSpec{
			Image:     supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.1.0-dev"},
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
			Lifecycle: &supersetv1alpha1.LifecycleSpec{
				Seed: &supersetv1alpha1.SeedTaskSpec{
					Source: supersetv1alpha1.SeedSourceSpec{Host: "postgres", Database: "prod", Username: "superset"},
				},
			},
		},
	}
	superset.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{
		LastCompletedChecksums: completedLifecycleChecksums(r, superset),
	}
	pod := &corev1.Pod{
		Name:      "test-web-server-abc",
		Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentWebServer),
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, pod).
		Build()
	r.Client = c
	r.Scheme = scheme

	result, err := r.drainIfNeeded(ctx, superset, "new-config", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("drainIfNeeded: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected drain to be skipped when only init will run, got %#v", result)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: pod.Name}, &corev1.Pod{}); err != nil {
		t.Fatalf("expected web-server pod to remain: %v", err)
	}
	assertNoEvents(t, recorder)
}

func TestDrainIfNeededSkipsForSameReleaseImageChange(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	recorder := events.NewFakeRecorder(10)
	r := &SupersetReconciler{Recorder: recorder}

	// Lifecycle completed on 6.0.0; the spec now asks for a build variant of
	// the same release.
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "test-uid",
		Spec: supersetv1alpha1.SupersetSpec{
			Image:     supersetv1alpha1.ImageSpec{Repository: "apache/superset", Tag: "6.0.0"},
			WebServer: &supersetv1alpha1.WebServerComponentSpec{},
		},
	}
	superset.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{
		Migrate: &supersetv1alpha1.TaskRefStatus{State: supersetv1alpha1.TaskStateComplete, Image: "apache/superset:6.0.0"},
	}
	completed := make(map[string]string)
	for _, step := range r.walkLifecycleCascade(superset, "config-checksum") {
		completed[step.Desc.TaskType] = step.TaskChecksum
	}
	superset.Status.Lifecycle.LastCompletedChecksums = completed
	superset.Status.Lifecycle.Migrate.CompletedChecksum = completed[taskTypeMigrate]
	superset.Spec.Image.Tag = "6.0.0-py312"

	pod := &corev1.Pod{
		Name:      "test-web-server-abc",
		Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentWebServer),
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(superset, pod).
		Build()
	r.Client = c
	r.Scheme = scheme

	if got := r.pendingLifecycleTasks(superset, "config-checksum"); len(got) != 1 || got[0] != "Init" {
		t.Fatalf("expected only init to re-run for a same-release image change, got %v", got)
	}
	result, err := r.drainIfNeeded(ctx, superset, "config-checksum", supersetv1alpha1.SupersetPhaseInitializing)
	if err != nil {
		t.Fatalf("drainIfNeeded: %v", err)
	}
	if !result.Complete {
		t.Fatalf("expected drain to be skipped for a same-release image change, got %#v", result)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: pod.Name}, &corev1.Pod{}); err != nil {
		t.Fatalf("expected web-server pod to remain: %v", err)
	}
	assertNoEvents(t, recorder)
}

// TestLifecycleChecksumsSurviveOperatorUpgrade pins the task checksums the
// operator computed before same-release detection existed. If they drift,
// every existing Superset re-runs migrate, with a drain, when the operator is
// upgraded.
func TestLifecycleChecksumsSurviveOperatorUpgrade(t *testing.T) {
	// These checksums were produced by running walkLifecycleCascade for the
	// Superset below on main without same-release detection. They stand in
	// for what is already stored in status.lifecycle.lastCompletedChecksums
	// on deployed clusters.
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
			Migrate: &supersetv1alpha1.TaskRefStatus{State: supersetv1alpha1.TaskStateComplete, Image: "apache/superset:6.0.0"},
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

	// A same-release change after the upgrade keeps that recorded migrate
	// checksum.
	superset.Spec.Image.Tag = "6.0.0-py312"
	for _, step := range r.walkLifecycleCascade(superset, "config-checksum") {
		if step.Desc.TaskType == taskTypeMigrate && step.TaskChecksum != migrateChecksum {
			t.Fatalf("expected migrate checksum %s after a same-release change, got %s", migrateChecksum, step.TaskChecksum)
		}
	}
}

func completedLifecycleChecksums(r *SupersetReconciler, superset *supersetv1alpha1.Superset) map[string]string {
	checksums := make(map[string]string)
	incomingChecksum := string(superset.UID)

	seedCmd := r.buildSeedCommand(superset)
	checksums[taskTypeSeed] = r.computeStepChecksum(incomingChecksum, taskTypeSeed, seedCmd, r.seedInputs(superset))
	incomingChecksum = checksums[taskTypeSeed]

	migrateCmd := defaultMigrateCommand(superset)
	checksums[taskTypeMigrate] = r.computeStepChecksum(incomingChecksum, taskTypeMigrate, migrateCmd, r.migrateInputs(superset))
	incomingChecksum = checksums[taskTypeMigrate]

	initCmd := defaultInitCommand(superset)
	checksums[taskTypeInit] = r.computeStepChecksum(incomingChecksum, taskTypeInit, initCmd, r.initInputs(superset))

	return checksums
}

func assertNextEventContains(t *testing.T, recorder *events.FakeRecorder, want string) {
	t.Helper()

	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, want) {
			t.Fatalf("expected event to contain %q, got %q", want, event)
		}
	default:
		t.Fatalf("expected event containing %q, got none", want)
	}
}

func assertNoEvents(t *testing.T, recorder *events.FakeRecorder) {
	t.Helper()

	select {
	case event := <-recorder.Events:
		t.Fatalf("expected no events, got %q", event)
	default:
	}
}

func TestDrainComponents_DeletesWorkloadsAndReportsDrained(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{
			WebServer:    &supersetv1alpha1.WebServerComponentSpec{},
			CeleryWorker: &supersetv1alpha1.CeleryWorkerComponentSpec{},
		},
	}
	workerName := "test-celery-worker"
	workerLabels := podOperatorLabels(string(common.ComponentCeleryWorker), "test", "test")

	webDeploy := &appsv1.Deployment{
		Name: "test-web-server", Namespace: "default",
		Labels:          podOperatorLabels(string(common.ComponentWebServer), "test", "test"),
		OwnerReferences: controllerRefTo(superset)}
	workerDeploy := &appsv1.Deployment{
		Name: workerName, Namespace: "default", Labels: workerLabels, OwnerReferences: controllerRefTo(superset)}
	// A celery-worker Service (non-web-server) should be deleted too.
	workerSvc := &corev1.Service{
		Name: workerName, Namespace: "default", Labels: workerLabels, OwnerReferences: controllerRefTo(superset)}
	// A user-managed HPA named after the worker Deployment (e.g. kubectl
	// autoscale) has no operator labels or owner and must survive the drain.
	userHPA := &autoscalingv2.HorizontalPodAutoscaler{Name: workerName, Namespace: "default"}

	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(superset, webDeploy, workerDeploy, workerSvc, userHPA).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	// No component pods exist, so drain completes in a single pass.
	drained, err := r.drainComponents(ctx, superset)
	if err != nil {
		t.Fatalf("drainComponents: %v", err)
	}
	if !drained {
		t.Fatal("expected drained=true when no component pods remain")
	}

	// Deployments deleted.
	for _, name := range []string{
		"test-web-server",
		"test-celery-worker",
	} {
		err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: "default"}, &appsv1.Deployment{})
		if err == nil {
			t.Errorf("expected Deployment %s deleted", name)
		}
	}
	// Worker Service deleted.
	if err := c.Get(ctx, client.ObjectKey{Name: workerSvc.Name, Namespace: "default"}, &corev1.Service{}); err == nil {
		t.Error("expected celery-worker Service deleted during drain")
	}
	if err := c.Get(ctx, client.ObjectKey{Name: workerName, Namespace: "default"}, &autoscalingv2.HorizontalPodAutoscaler{}); err != nil {
		t.Errorf("expected user-managed HPA to survive drain: %v", err)
	}
}

// Upgrade: resources created before the operator stamped the parent label are
// controlled by the CR but carry no operator labels. The owner-checked name
// fallback still deletes them, so the drain doesn't wait on them forever.
func TestDrainComponents_DeletesOwnedResourcesWithoutLabels(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: supersetv1alpha1.SupersetSpec{CeleryWorker: &supersetv1alpha1.CeleryWorkerComponentSpec{}},
	}
	name := "test-celery-worker"
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset,
		&appsv1.Deployment{Name: name, Namespace: "default", OwnerReferences: controllerRefTo(superset)},
		&autoscalingv2.HorizontalPodAutoscaler{Name: name, Namespace: "default", OwnerReferences: controllerRefTo(superset)},
		&policyv1.PodDisruptionBudget{Name: name, Namespace: "default", OwnerReferences: controllerRefTo(superset)},
	).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	drained, err := r.drainComponents(ctx, superset)
	if err != nil {
		t.Fatalf("drainComponents: %v", err)
	}
	if !drained {
		t.Fatal("expected drained=true when no component pods remain")
	}
	for _, obj := range []client.Object{&appsv1.Deployment{}, &autoscalingv2.HorizontalPodAutoscaler{}, &policyv1.PodDisruptionBudget{}} {
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: "default"}, obj); err == nil {
			t.Errorf("expected owned %T without labels deleted during drain", obj)
		}
	}
}

func TestDrainComponents_WaitsForComponentPods(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
		Spec: supersetv1alpha1.SupersetSpec{WebServer: &supersetv1alpha1.WebServerComponentSpec{}},
	}
	// A surviving web-server pod blocks drain completion.
	pod := &corev1.Pod{
		Name: "test-web-server-x", Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentWebServer),
		}}
	// An init pod must NOT block drain.
	initPod := &corev1.Pod{
		Name: "test-init-y", Namespace: "default",
		Labels: map[string]string{
			common.LabelKeyParent:    "test",
			common.LabelKeyComponent: string(common.ComponentInit),
		}}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset, pod, initPod).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}

	drained, err := r.drainComponents(ctx, superset)
	if err != nil {
		t.Fatalf("drainComponents: %v", err)
	}
	if drained {
		t.Fatal("expected drained=false while a component pod remains")
	}
}

func TestHasExistingWebServerWorkload(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default",
	}

	t.Run("no workload returns false", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		has, err := r.hasExistingWebServerWorkload(ctx, superset)
		if err != nil {
			t.Fatalf("hasExistingWebServerWorkload: %v", err)
		}
		if has {
			t.Error("expected no workload")
		}
	})

	t.Run("deployment with replicas returns true", func(t *testing.T) {
		one := int32(1)
		deploy := &appsv1.Deployment{
			Name: "test-web-server", Namespace: "default",
			Spec: appsv1.DeploymentSpec{Replicas: &one},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset, deploy).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		has, err := r.hasExistingWebServerWorkload(ctx, superset)
		if err != nil {
			t.Fatalf("hasExistingWebServerWorkload: %v", err)
		}
		if !has {
			t.Error("expected workload present")
		}
	})

	t.Run("live web-server pod returns true even without deployment", func(t *testing.T) {
		pod := &corev1.Pod{
			Name: "test-web-server-z", Namespace: "default",
			Labels: map[string]string{
				common.LabelKeyParent:    "test",
				common.LabelKeyComponent: string(common.ComponentWebServer),
			}}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(superset, pod).Build()
		r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		has, err := r.hasExistingWebServerWorkload(ctx, superset)
		if err != nil {
			t.Fatalf("hasExistingWebServerWorkload: %v", err)
		}
		if !has {
			t.Error("expected live pod to count as a workload")
		}
	})
}
