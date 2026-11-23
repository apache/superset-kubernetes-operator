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
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

func TestReconcile_CreatesParentOwnedComponentResources(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{}
	spec.CeleryBeat = &supersetv1alpha1.CeleryBeatComponentSpec{}
	spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{}
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{}
	spec.McpServer = &supersetv1alpha1.McpServerComponentSpec{}
	connectionRef := func(secretName, key string) *corev1.SecretKeySelector {
		return &corev1.SecretKeySelector{Name: secretName, Key: key}
	}
	spec.Metastore = &supersetv1alpha1.MetastoreSpec{
		Connection: &supersetv1alpha1.ConnectionSpec{HostFrom: connectionRef("db-endpoint", "host"), PortFrom: connectionRef("db-endpoint", "port"), DatabaseFrom: connectionRef("db-credentials", "dbname"), UsernameFrom: connectionRef("db-credentials", "user"), PasswordFrom: connectionRef("db-credentials", "password")},
	}
	spec.Valkey = &supersetv1alpha1.ValkeySpec{
		Connection: &supersetv1alpha1.ConnectionSpec{HostFrom: connectionRef("valkey-connection", "endpoint"), PortFrom: connectionRef("valkey-connection", "port"), UsernameFrom: connectionRef("valkey-connection", "username"), PasswordFrom: connectionRef("valkey-connection", "password")},
	}

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	for _, name := range []string{
		"test-web-server",
		"test-celery-worker",
		"test-celery-beat",
		"test-celery-flower",
		"test-websocket-server",
		"test-mcp-server",
	} {
		deploy := &appsv1.Deployment{}
		if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, deploy); err != nil {
			t.Fatalf("expected Deployment %s: %v", name, err)
		}
		if !isOwnedBy(deploy, superset) {
			t.Fatalf("expected Deployment %s to be owned by Superset", name)
		}
		if name == "test-celery-worker" {
			probe := deploy.Spec.Template.Spec.Containers[0].LivenessProbe
			if probe == nil || probe.Exec == nil {
				t.Errorf("Deployment %s: expected default exec liveness probe, got %+v", name, probe)
			}
		}
		if name == "test-websocket-server" { // Node.js; does not consume Superset Python connection config.
			continue
		}
		wantRefs := map[string]struct{ secret, key string }{
			"SUPERSET_OPERATOR__DB_HOST":     {"db-endpoint", "host"},
			"SUPERSET_OPERATOR__DB_PORT":     {"db-endpoint", "port"},
			"SUPERSET_OPERATOR__DB_NAME":     {"db-credentials", "dbname"},
			"SUPERSET_OPERATOR__DB_USER":     {"db-credentials", "user"},
			"SUPERSET_OPERATOR__DB_PASS":     {"db-credentials", "password"},
			"SUPERSET_OPERATOR__VALKEY_HOST": {"valkey-connection", "endpoint"},
			"SUPERSET_OPERATOR__VALKEY_PORT": {"valkey-connection", "port"},
			"SUPERSET_OPERATOR__VALKEY_USER": {"valkey-connection", "username"},
			"SUPERSET_OPERATOR__VALKEY_PASS": {"valkey-connection", "password"},
		}
		for _, env := range deploy.Spec.Template.Spec.Containers[0].Env {
			want, ok := wantRefs[env.Name]
			if !ok {
				continue
			}
			if env.Value != "" || env.ValueFrom == nil || env.ValueFrom.SecretKeyRef == nil ||
				env.ValueFrom.SecretKeyRef.Name != want.secret || env.ValueFrom.SecretKeyRef.Key != want.key {
				t.Errorf("Deployment %s env %s: expected %s/%s SecretKeyRef, got %+v", name, env.Name, want.secret, want.key, env)
			}
			delete(wantRefs, env.Name)
		}
		if len(wantRefs) != 0 {
			t.Errorf("Deployment %s missing Secret-backed connection env vars: %v", name, wantRefs)
		}
	}

	for _, name := range []string{"test-web-server-config", "test-celery-worker-config", "test-mcp-server-config"} {
		cm := &corev1.ConfigMap{}
		if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, cm); err != nil {
			t.Fatalf("expected ConfigMap %s: %v", name, err)
		}
	}

	for _, name := range []string{"test-web-server", "test-celery-flower", "test-websocket-server", "test-mcp-server"} {
		svc := &corev1.Service{}
		if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, svc); err != nil {
			t.Fatalf("expected Service %s: %v", name, err)
		}
	}
}

func TestReconcile_ExternalScalingLeavesReplicasToExternalController(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	// Inherited by every component; the externally scaled worker must ignore it.
	spec.Autoscaling = &supersetv1alpha1.AutoscalingSpec{MaxReplicas: 10}
	spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
		ScalingMode: new(supersetv1alpha1.ScalingModeExternal),
	}
	// Created fresh by this reconcile, so it covers the create path.
	spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{
		ScalingMode: new(supersetv1alpha1.ScalingModeExternal),
	}
	superset := &supersetv1alpha1.Superset{Name: "test", Namespace: "default", UID: "uid-1", Spec: spec}

	// An external controller (e.g. KEDA) has scaled the worker to 7, and the
	// operator's HPA from before the switch to External is still present.
	workerDeploy := &appsv1.Deployment{
		Name: "test-celery-worker", Namespace: "default",
		Spec: appsv1.DeploymentSpec{Replicas: new(int32(7))},
	}
	workerHPA := &autoscalingv2.HorizontalPodAutoscaler{Name: "test-celery-worker", Namespace: "default", OwnerReferences: controllerRefTo(superset)}

	c := reconcileOnce(t, scheme, superset).WithObjects(workerDeploy, workerHPA).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("expected worker Deployment: %v", err)
	}
	if deploy.Spec.Replicas == nil {
		t.Error("worker replicas = nil, want the externally set 7")
	} else if *deploy.Spec.Replicas != 7 {
		t.Errorf("worker replicas = %d, want the externally set 7", *deploy.Spec.Replicas)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker", Namespace: "default"}, &autoscalingv2.HorizontalPodAutoscaler{}); err == nil {
		t.Error("expected the operator HPA for the externally scaled worker to be deleted")
	}
	flower := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-flower", Namespace: "default"}, flower); err != nil {
		t.Fatalf("expected flower Deployment: %v", err)
	}
	if flower.Spec.Replicas != nil {
		t.Errorf("new flower replicas = %d, want unset so the external controller owns them", *flower.Spec.Replicas)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server", Namespace: "default"}, &autoscalingv2.HorizontalPodAutoscaler{}); err != nil {
		t.Errorf("expected inherited autoscaling to still create the web-server HPA: %v", err)
	}
}

func TestReconcile_DisabledComponentDeletesParentOwnedResources(t *testing.T) {
	scheme := testScheme(t)

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: minimalSupersetSpec(),
	}
	workerDeploy := &appsv1.Deployment{
		Name: "test-celery-worker", Namespace: "default", OwnerReferences: controllerRefTo(superset),
		Labels: podOperatorLabels(string(common.ComponentCeleryWorker), "test", "test")}
	workerConfig := &corev1.ConfigMap{Name: "test-celery-worker-config", Namespace: "default"}

	c := reconcileOnce(t, scheme, superset).WithObjects(workerDeploy, workerConfig).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker", Namespace: "default"}, &appsv1.Deployment{}); err == nil {
		t.Fatal("expected disabled celery worker Deployment to be deleted")
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker-config", Namespace: "default"}, &corev1.ConfigMap{}); err == nil {
		t.Fatal("expected disabled celery worker ConfigMap to be deleted")
	}
}

func TestReconcile_WebsocketInlineConfigCreatesConfigMapAndMount(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.Environment = new(supersetv1alpha1.EnvironmentDevelopment)
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image:  &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
		Config: &apiextensionsv1.JSON{Raw: []byte(`{"port":8080,"jwtSecret":"dev-secret"}`)},
	}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server-config", Namespace: "default"}, cm); err != nil {
		t.Fatalf("expected websocket ConfigMap: %v", err)
	}
	if got := cm.Labels["superset.apache.org/parent"]; got != "test" {
		t.Errorf("websocket ConfigMap missing parent label (got %q)", got)
	}
	if cm.Data["config.json"] == "" || !containsAll(cm.Data["config.json"], []string{`"port": 8080`, `"jwtSecret": "dev-secret"`}) {
		t.Fatalf("unexpected websocket config data: %q", cm.Data["config.json"])
	}

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("expected websocket Deployment: %v", err)
	}
	if deploy.Spec.Template.Annotations["superset.apache.org/config-checksum"] == "" {
		t.Fatal("expected websocket config checksum annotation")
	}
	vol := findVolume(deploy.Spec.Template.Spec.Volumes, "websocket-config")
	if vol == nil || vol.ConfigMap == nil || vol.ConfigMap.Name != "test-websocket-server-config" {
		t.Fatalf("expected websocket ConfigMap volume, got %#v", vol)
	}
	mount := findVolumeMount(deploy.Spec.Template.Spec.Containers[0].VolumeMounts, "websocket-config")
	if mount == nil || mount.MountPath != "/home/superset-websocket/config.json" || mount.SubPath != "config.json" {
		t.Fatalf("expected websocket config mount, got %#v", mount)
	}
}

// Defense in depth: inline websocket config (which usually carries the JWT
// secret) is ignored outside Development even if the CR slipped past CEL.
func TestReconcile_WebsocketInlineConfigIgnoredOutsideDevelopment(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.Environment = new(supersetv1alpha1.EnvironmentProduction)
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image:  &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
		Config: &apiextensionsv1.JSON{Raw: []byte(`{"port":8080,"jwtSecret":"prod-secret"}`)},
	}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server-config", Namespace: "default"}, &corev1.ConfigMap{}); err == nil {
		t.Fatal("expected no websocket ConfigMap outside Development")
	}
	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("expected websocket Deployment: %v", err)
	}
	if vol := findVolume(deploy.Spec.Template.Spec.Volumes, "websocket-config"); vol != nil {
		t.Fatalf("expected no websocket config volume outside Development, got %#v", vol)
	}
}

func TestReconcile_WebsocketConfigFromMountsSecret(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image: &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
		ConfigFrom: &corev1.SecretKeySelector{
			Name: "ws-config",
			Key:  "config.json",
		},
	}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server-config", Namespace: "default"}, &corev1.ConfigMap{}); err == nil {
		t.Fatal("did not expect an operator-owned websocket ConfigMap for configFrom")
	}

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("expected websocket Deployment: %v", err)
	}
	if deploy.Spec.Template.Annotations["superset.apache.org/config-checksum"] == "" {
		t.Fatal("expected websocket config reference checksum annotation")
	}
	vol := findVolume(deploy.Spec.Template.Spec.Volumes, "websocket-config")
	if vol == nil || vol.Secret == nil || vol.Secret.SecretName != "ws-config" {
		t.Fatalf("expected websocket Secret volume, got %#v", vol)
	}
	if len(vol.Secret.Items) != 1 || vol.Secret.Items[0].Key != "config.json" || vol.Secret.Items[0].Path != "config.json" {
		t.Fatalf("expected websocket Secret key mapping, got %#v", vol.Secret.Items)
	}
}

func TestReconcile_LogLevelWiringAndRestartScope(t *testing.T) {
	scheme := testScheme(t)
	topLevel := supersetv1alpha1.LogLevelWarning
	webLevel := supersetv1alpha1.LogLevelDebug
	spec := minimalSupersetSpec()
	spec.LogLevel = &topLevel
	spec.WebServer.LogLevel = &webLevel
	spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{}
	spec.CeleryBeat = &supersetv1alpha1.CeleryBeatComponentSpec{}
	spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{}
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image:      &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
		ConfigFrom: &corev1.SecretKeySelector{Name: "ws-config", Key: "config.json"},
	}
	superset := &supersetv1alpha1.Superset{Name: "test", Namespace: "default", UID: "uid-1", Spec: spec}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	deployments := make(map[string]*appsv1.Deployment)
	for _, name := range []string{"test-web-server", "test-celery-worker", "test-celery-beat", "test-celery-flower", "test-websocket-server"} {
		deployments[name] = &appsv1.Deployment{}
		if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, deployments[name]); err != nil {
			t.Fatalf("expected Deployment %s: %v", name, err)
		}
	}

	envValue := func(deploy *appsv1.Deployment, name string) string {
		for _, env := range deploy.Spec.Template.Spec.Containers[0].Env {
			if env.Name == name {
				return env.Value
			}
		}
		return ""
	}
	assert.Equal(t, "DEBUG", envValue(deployments["test-web-server"], "SUPERSET_OPERATOR__LOG_LEVEL"))
	// The typed logLevel does not drive Gunicorn: GUNICORN_LOGLEVEL comes only
	// from webServer.gunicorn.logLevel (default info).
	assert.Equal(t, "info", envValue(deployments["test-web-server"], "GUNICORN_LOGLEVEL"))
	assert.Equal(t, "WARNING", envValue(deployments["test-celery-worker"], "SUPERSET_OPERATOR__LOG_LEVEL"))
	assert.Equal(t, "WARNING", envValue(deployments["test-celery-flower"], "FLOWER_LOGGING"))
	assert.Empty(t, envValue(deployments["test-websocket-server"], "LOG_LEVEL"))
	assert.Contains(t, deployments["test-celery-worker"].Spec.Template.Spec.Containers[0].Command, "--loglevel=warning")
	assert.Contains(t, deployments["test-celery-beat"].Spec.Template.Spec.Containers[0].Command, "--loglevel=warning")

	before := make(map[string]corev1.PodTemplateSpec)
	for name, deploy := range deployments {
		before[name] = *deploy.Spec.Template.DeepCopy()
	}

	// Capture the rendered config and checksum before changing the log level.
	webConfigBefore := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "test-web-server-config", Namespace: "default",
	}, webConfigBefore); err != nil {
		t.Fatalf("getting web-server ConfigMap: %v", err)
	}

	// Capture the Deployment's config checksum.
	configHashBefore := deployments["test-web-server"].
		Spec.Template.Annotations["superset.apache.org/config-checksum"]

	// Capture init's inputs. A log-level-only change must not invalidate
	// either its rendered config or its injected environment variables.
	initInputsBefore := r.initInputs(superset)

	nextLevel := supersetv1alpha1.LogLevelError
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test", Namespace: "default"}, superset); err != nil {
		t.Fatalf("getting reconciled Superset: %v", err)
	}
	superset.Spec.WebServer.LogLevel = &nextLevel
	if err := c.Update(context.Background(), superset); err != nil {
		t.Fatalf("updating Superset: %v", err)
	}
	doReconcile(t, r)

	for name, wantUnchanged := range map[string]bool{
		"test-celery-worker":    true,
		"test-celery-beat":      true,
		"test-celery-flower":    true,
		"test-websocket-server": true,
	} {
		deploy := &appsv1.Deployment{}
		if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, deploy); err != nil {
			t.Fatalf("getting Deployment %s: %v", name, err)
		}
		if wantUnchanged && !reflect.DeepEqual(before[name], deploy.Spec.Template) {
			t.Errorf("%s pod template changed when only web-server log level changed", name)
		}
	}
	updatedWeb := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server", Namespace: "default"}, updatedWeb); err != nil {
		t.Fatalf("getting updated web-server Deployment: %v", err)
	}
	assert.Equal(t, "ERROR", envValue(updatedWeb, "SUPERSET_OPERATOR__LOG_LEVEL"))
	assert.Equal(t, "info", envValue(updatedWeb, "GUNICORN_LOGLEVEL"))
	if reflect.DeepEqual(before["test-web-server"], updatedWeb.Spec.Template) {
		t.Fatal("web-server pod template did not change when its log level changed")
	}

	// The rendered ConfigMap must remain unchanged.
	webConfigAfter := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "test-web-server-config", Namespace: "default",
	}, webConfigAfter); err != nil {
		t.Fatalf("getting updated web-server ConfigMap: %v", err)
	}

	assert.Equal(t, webConfigBefore.Data, webConfigAfter.Data,
		"rendered config should not change when only log level changes")

	// ConfigHash must remain unchanged, otherwise unrelated config changes
	// could trigger lifecycle tasks or unnecessary component restarts.
	configHashAfter := updatedWeb.Spec.Template.Annotations["superset.apache.org/config-checksum"]

	assert.Equal(t, configHashBefore, configHashAfter,
		"ConfigHash should not change when only log level changes")

	// Neither init's rendered config nor its injected environment variables
	// should change. In particular, changing log level must not re-run init.
	initInputsAfter := r.initInputs(superset)

	assert.Equal(t, initInputsBefore, initInputsAfter,
		"init inputs should not change when only log level changes")
}

func TestReconcile_LogLevelWithDisabledCeleryPreset(t *testing.T) {
	scheme := testScheme(t)
	level := supersetv1alpha1.LogLevelError
	disabled := supersetv1alpha1.Preset("disabled")

	spec := minimalSupersetSpec()
	spec.LogLevel = &level
	spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
		Celery: &supersetv1alpha1.CeleryWorkerProcessSpec{
			Preset: &disabled,
		},
	}
	spec.CeleryBeat = &supersetv1alpha1.CeleryBeatComponentSpec{}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	for _, name := range []string{"test-celery-worker", "test-celery-beat"} {
		deploy := &appsv1.Deployment{}
		if err := c.Get(context.Background(), types.NamespacedName{
			Name: name, Namespace: "default",
		}, deploy); err != nil {
			t.Fatalf("expected Celery Deployment %s: %v", name, err)
		}

		command := deploy.Spec.Template.Spec.Containers[0].Command
		assert.Contains(t, command, "--loglevel=error")
	}
}

// The websocket server doesn't read superset_config.py and has its own native
// websocketServer.config.logLevel, so it ignores spec.logLevel entirely.
func TestReconcile_WebsocketIgnoresLogLevel(t *testing.T) {
	scheme := testScheme(t)
	spec := minimalSupersetSpec()
	spec.LogLevel = new(supersetv1alpha1.LogLevelDebug)
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image: &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
	}
	superset := &supersetv1alpha1.Superset{Name: "test", Namespace: "default", UID: "uid-1", Spec: spec}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("expected websocket Deployment: %v", err)
	}
	for _, env := range deploy.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "LOG_LEVEL" || env.Name == "SUPERSET_OPERATOR__LOG_LEVEL" {
			t.Fatalf("did not expect log-level env var %s on websocket server", env.Name)
		}
	}
}

func TestReconcile_CeleryFlowerLogLevelOverride(t *testing.T) {
	scheme := testScheme(t)

	topLevel := supersetv1alpha1.LogLevelWarning
	flowerLevel := supersetv1alpha1.LogLevelCritical

	spec := minimalSupersetSpec()
	spec.LogLevel = &topLevel
	spec.CeleryFlower = &supersetv1alpha1.CeleryFlowerComponentSpec{
		LogLevel: &flowerLevel,
	}

	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: events.NewFakeRecorder(10),
	}
	doReconcile(t, r)

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{
		Name:      "test-celery-flower",
		Namespace: "default",
	}, deploy); err != nil {
		t.Fatalf("expected Flower Deployment: %v", err)
	}

	envValue := func(deploy *appsv1.Deployment, name string) string {
		for _, env := range deploy.Spec.Template.Spec.Containers[0].Env {
			if env.Name == name {
				return env.Value
			}
		}
		return ""
	}

	assert.Equal(t, "CRITICAL", envValue(
		deploy,
		"FLOWER_LOGGING",
	))
}

func TestReconcile_BootstrapScriptAppliesToPythonComponentsOnly(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.BootstrapScript = new("echo top-level")
	spec.CeleryWorker = &supersetv1alpha1.CeleryWorkerComponentSpec{
		BootstrapScript: new("echo worker"),
	}
	spec.WebsocketServer = &supersetv1alpha1.WebsocketServerComponentSpec{
		Image: &supersetv1alpha1.ImageOverrideSpec{Repository: new("example.com/superset-websocket")},
	}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	webCM := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server-config", Namespace: "default"}, webCM); err != nil {
		t.Fatalf("expected web ConfigMap: %v", err)
	}
	if webCM.Data["superset_bootstrap.sh"] != "echo top-level" {
		t.Fatalf("expected top-level bootstrap on web, got %q", webCM.Data["superset_bootstrap.sh"])
	}

	workerCM := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker-config", Namespace: "default"}, workerCM); err != nil {
		t.Fatalf("expected worker ConfigMap: %v", err)
	}
	if workerCM.Data["superset_bootstrap.sh"] != "echo worker" {
		t.Fatalf("expected worker bootstrap override, got %q", workerCM.Data["superset_bootstrap.sh"])
	}
	workerDeploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-celery-worker", Namespace: "default"}, workerDeploy); err != nil {
		t.Fatalf("expected worker Deployment: %v", err)
	}
	workerCommand := workerDeploy.Spec.Template.Spec.Containers[0].Command
	if len(workerCommand) < 3 || !strings.Contains(workerCommand[2], "superset_bootstrap.sh") {
		t.Fatalf("expected worker command to source bootstrap, got %#v", workerCommand)
	}

	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-websocket-server-config", Namespace: "default"}, &corev1.ConfigMap{}); err == nil {
		t.Fatal("did not expect top-level bootstrap ConfigMap for websocket")
	}
}

// TestReconcile_ComponentResourcesCarryLabels asserts that every parent-owned
// component resource (Deployment, ConfigMap, Service, HPA, PDB) carries the
// operator-managed labels on its ObjectMeta. The internals doc promises label
// discoverability via `kubectl … -l app.kubernetes.io/instance=<parent>`, so
// missing labels on any of these would silently break that contract.
func TestReconcile_ComponentResourcesCarryLabels(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	expected := map[string]string{
		"app.kubernetes.io/name":      "superset",
		"app.kubernetes.io/component": "web-server",
		"app.kubernetes.io/instance":  "test",
		"superset.apache.org/parent":  "test",
	}
	assertLabels := func(t *testing.T, kind string, labels map[string]string) {
		t.Helper()
		for k, want := range expected {
			if got := labels[k]; got != want {
				t.Errorf("%s missing label %s=%s (got %q)", kind, k, want, got)
			}
		}
	}

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("get Deployment: %v", err)
	}
	assertLabels(t, "Deployment", deploy.Labels)
	if got := deploy.Spec.Template.Labels["superset.apache.org/parent"]; got != "test" {
		t.Errorf("Deployment pod template missing label superset.apache.org/parent=test (got %q)", got)
	}

	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server-config", Namespace: "default"}, cm); err != nil {
		t.Fatalf("get ConfigMap: %v", err)
	}
	assertLabels(t, "ConfigMap", cm.Labels)

	svc := &corev1.Service{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server", Namespace: "default"}, svc); err != nil {
		t.Fatalf("get Service: %v", err)
	}
	assertLabels(t, "Service", svc.Labels)
}

// TestReconcile_DeploymentTemplateLabelsAndAnnotations asserts that
// user-supplied deploymentTemplate labels/annotations land on the Deployment's
// ObjectMeta (merged top-level + per-component), while operator-managed labels
// still win on conflict and cannot be removed.
func TestReconcile_DeploymentTemplateLabelsAndAnnotations(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	spec.DeploymentTemplate = &supersetv1alpha1.DeploymentTemplate{
		Labels:      map[string]string{"team": "data", "tier": "top"},
		Annotations: map[string]string{"owner": "platform"},
	}
	spec.WebServer.DeploymentTemplate = &supersetv1alpha1.DeploymentTemplate{
		// Component overrides "tier" and tries (in vain) to override the
		// operator-managed component label.
		Labels:      map[string]string{"tier": "web", "app.kubernetes.io/component": "hijack"},
		Annotations: map[string]string{"scrape": "true"},
	}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-web-server", Namespace: "default"}, deploy); err != nil {
		t.Fatalf("get Deployment: %v", err)
	}

	// User labels present; component value wins over top-level on "tier".
	if got := deploy.Labels["team"]; got != "data" {
		t.Errorf("Deployment label team = %q, want data", got)
	}
	if got := deploy.Labels["tier"]; got != "web" {
		t.Errorf("Deployment label tier = %q, want web (component overrides top-level)", got)
	}
	// Operator-managed label wins over the user's hijack attempt.
	if got := deploy.Labels["app.kubernetes.io/component"]; got != "web-server" {
		t.Errorf("Deployment label app.kubernetes.io/component = %q, want web-server (operator protected)", got)
	}
	// Annotations merge from both levels.
	if got := deploy.Annotations["owner"]; got != "platform" {
		t.Errorf("Deployment annotation owner = %q, want platform", got)
	}
	if got := deploy.Annotations["scrape"]; got != "true" {
		t.Errorf("Deployment annotation scrape = %q, want true", got)
	}
}

func TestReconcile_LifecycleCreatesParentOwnedTaskJobAndStatus(t *testing.T) {
	scheme := testScheme(t)

	spec := minimalSupersetSpec()
	topLevelLogLevel := supersetv1alpha1.LogLevelWarning
	lifecycleLogLevel := supersetv1alpha1.LogLevelError
	spec.LogLevel = &topLevelLogLevel
	spec.Lifecycle = &supersetv1alpha1.LifecycleSpec{LogLevel: &lifecycleLogLevel}
	superset := &supersetv1alpha1.Superset{
		Name: "test", Namespace: "default", UID: "uid-1",
		Spec: spec,
	}

	c := reconcileOnce(t, scheme, superset).Build()
	r := &SupersetReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	doReconcile(t, r)

	jobs := &batchv1.JobList{}
	if err := c.List(context.Background(), jobs,
		client.MatchingLabels{"superset.apache.org/instance": "test-migrate"},
	); err != nil {
		t.Fatalf("list task jobs: %v", err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("expected one migrate task job, got %d", len(jobs.Items))
	}
	if jobs.Items[0].Labels["superset.apache.org/parent"] != "test" {
		t.Fatalf("expected task job parent label, got %q", jobs.Items[0].Labels["superset.apache.org/parent"])
	}
	if got := jobs.Items[0].Spec.Template.Labels["superset.apache.org/parent"]; got != "test" {
		t.Fatalf("expected task pod template parent label, got %q", got)
	}
	var logLevelEnv *corev1.EnvVar
	for i := range jobs.Items[0].Spec.Template.Spec.Containers[0].Env {
		env := &jobs.Items[0].Spec.Template.Spec.Containers[0].Env[i]
		if env.Name == "SUPERSET_OPERATOR__LOG_LEVEL" {
			logLevelEnv = env
			break
		}
	}
	if logLevelEnv == nil || logLevelEnv.Value != "ERROR" {
		t.Fatalf("expected lifecycle log level ERROR overriding top-level warning, got %+v", logLevelEnv)
	}

	updated := &supersetv1alpha1.Superset{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test", Namespace: "default"}, updated); err != nil {
		t.Fatalf("get Superset: %v", err)
	}
	if updated.Status.Lifecycle == nil || updated.Status.Lifecycle.Migrate == nil {
		t.Fatal("expected migrate status on parent lifecycle status")
	}
	if updated.Status.Lifecycle.Migrate.State != "Running" {
		t.Fatalf("expected migrate state Running, got %q", updated.Status.Lifecycle.Migrate.State)
	}
	if updated.Status.Lifecycle.Migrate.DesiredChecksum == "" {
		t.Fatal("expected migrate desired checksum")
	}
	if jobs.Items[0].Name != "test-migrate" {
		t.Fatalf("expected deterministic migrate Job name, got %q", jobs.Items[0].Name)
	}
}

func containsAll(s string, needles []string) bool {
	for _, needle := range needles {
		if !strings.Contains(s, needle) {
			return false
		}
	}
	return true
}

func findVolume(volumes []corev1.Volume, name string) *corev1.Volume {
	for i := range volumes {
		if volumes[i].Name == name {
			return &volumes[i]
		}
	}
	return nil
}

func findVolumeMount(mounts []corev1.VolumeMount, name string) *corev1.VolumeMount {
	for i := range mounts {
		if mounts[i].Name == name {
			return &mounts[i]
		}
	}
	return nil
}
