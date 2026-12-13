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
	"encoding/json"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

func TestStableImportNames(t *testing.T) {
	db := importTestDatabase()

	if stableImportJobName(db, "Database") != stableImportJobName(db, "Database") {
		t.Error("job name must be deterministic")
	}
	if stableImportJobName(db, "Database") == stableImportJobName(db, "Dataset") {
		t.Error("job name must differ by kind")
	}
	other := importTestDatabase()
	other.Namespace = "other"
	if stableImportJobName(db, "Database") == stableImportJobName(other, "Database") {
		t.Error("job name must differ by namespace")
	}
	if stableImportConfigMapName(db, "Database", "a") == stableImportConfigMapName(db, "Database", "b") {
		t.Error("ConfigMap name must differ by checksum")
	}

	long := importTestDatabase()
	long.Name = strings.Repeat("a", 100)
	for _, n := range []string{stableImportJobName(long, "Database"), stableImportConfigMapName(long, "Database", "x")} {
		if len(n) > 63 {
			t.Errorf("name %q exceeds 63 characters", n)
		}
	}
}

func TestImportParentName(t *testing.T) {
	if got := importParentName(importTestDatabase()); got != "parent" {
		t.Errorf("database parent = %q", got)
	}
	if got := importParentName(importTestDataset()); got != "parent" {
		t.Errorf("dataset parent = %q", got)
	}
	if got := importParentName(&corev1.ConfigMap{}); got != "" {
		t.Errorf("unsupported type parent = %q, want empty", got)
	}
}

func TestImportChecksum(t *testing.T) {
	a := importChecksum(map[string]string{"k": "v"})
	if a == "" || a != importChecksum(map[string]string{"k": "v"}) {
		t.Error("checksum must be non-empty and deterministic")
	}
	if a == importChecksum(map[string]string{"k": "w"}) {
		t.Error("checksum must change with the input")
	}
}

func TestBuildImportJob(t *testing.T) {
	sel := importTestSelector("api", "pass")
	cfg := importJobConfig{
		Image:    "apache/superset:6.1.0",
		Child:    importTestDatabase(),
		Kind:     "Database",
		Checksum: "sha256:abcdef",
		Settings: map[string]string{"name": "analytics"},
		Secrets:  map[string]*corev1.SecretKeySelector{"SUPERSET_PASSWORD": &sel},
	}
	labels := map[string]string{"k": "v"}
	job := buildImportJob(cfg, "job", "cm", labels, "abcdef")

	if job.Name != "job" || job.Namespace != "default" {
		t.Errorf("unexpected metadata %s/%s", job.Namespace, job.Name)
	}
	if *job.Spec.BackoffLimit != 0 {
		t.Errorf("backoffLimit = %d, want 0 (operator-managed retries)", *job.Spec.BackoffLimit)
	}
	if *job.Spec.ActiveDeadlineSeconds != int64(importJobTimeout.Seconds()) {
		t.Errorf("activeDeadlineSeconds = %d", *job.Spec.ActiveDeadlineSeconds)
	}
	if job.Annotations["superset.apache.org/import-checksum"] != "sha256:abcdef" {
		t.Errorf("checksum annotation = %q", job.Annotations["superset.apache.org/import-checksum"])
	}
	pod := job.Spec.Template.Spec
	if pod.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %s", pod.RestartPolicy)
	}
	if len(pod.Containers) != 1 {
		t.Fatalf("expected 1 container, got %d", len(pod.Containers))
	}
	c := pod.Containers[0]
	if c.Name != common.Container || c.Image != cfg.Image {
		t.Errorf("container = %s / %s", c.Name, c.Image)
	}
	if len(c.Command) != 2 || c.Command[0] != "python" || c.Command[1] != importScriptPath {
		t.Errorf("command = %v", c.Command)
	}
	if pod.Volumes[0].ConfigMap.Name != "cm" {
		t.Errorf("runner volume ConfigMap = %q", pod.Volumes[0].ConfigMap.Name)
	}

	var gotSettings map[string]string
	var secretEnv *corev1.EnvVar
	for i := range c.Env {
		switch c.Env[i].Name {
		case "SUPERSET_IMPORT_SETTINGS":
			if err := json.Unmarshal([]byte(c.Env[i].Value), &gotSettings); err != nil {
				t.Fatalf("settings env is not JSON: %v", err)
			}
		case "SUPERSET_PASSWORD":
			secretEnv = &c.Env[i]
		}
	}
	if gotSettings["name"] != "analytics" {
		t.Errorf("settings = %v", gotSettings)
	}
	if secretEnv == nil || secretEnv.Value != "" || secretEnv.ValueFrom.SecretKeyRef.Name != "api" {
		t.Errorf("secret must be injected via SecretKeyRef, got %+v", secretEnv)
	}
}

// importJobFixture builds a fake client and a baseline Job config for ensureImportJob tests.
func importJobFixture(t *testing.T, objs ...client.Object) (client.Client, importJobConfig, *supersetv1alpha1.SupersetDatabase) {
	t.Helper()
	db := importTestDatabase()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(append([]client.Object{db}, objs...)...).Build()
	return c, importJobConfig{
		Image:      "apache/superset:latest",
		Child:      db,
		ParentName: "parent",
		Kind:       "Database",
		Checksum:   "sha256:aaaaaaaaaaaaaaaa",
		Settings:   map[string]string{"name": "analytics"},
	}, db
}

func setImportJobStatus(t *testing.T, c client.Client, key types.NamespacedName, mutate func(*batchv1.JobStatus)) {
	t.Helper()
	job := &batchv1.Job{}
	if err := c.Get(context.Background(), key, job); err != nil {
		t.Fatal(err)
	}
	mutate(&job.Status)
	if err := c.Status().Update(context.Background(), job); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureImportJob(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects incomplete config", func(t *testing.T) {
		c, cfg, _ := importJobFixture(t)
		scheme := testScheme(t)
		for name, mutate := range map[string]func(*importJobConfig){
			"no child":    func(c *importJobConfig) { c.Child = nil },
			"no image":    func(c *importJobConfig) { c.Image = "" },
			"no checksum": func(c *importJobConfig) { c.Checksum = "" },
		} {
			bad := cfg
			mutate(&bad)
			if _, _, err := ensureImportJob(ctx, c, scheme, bad); err == nil {
				t.Errorf("%s: expected error", name)
			}
		}
	})

	t.Run("falls back to the child's parent name", func(t *testing.T) {
		c, cfg, _ := importJobFixture(t)
		cfg.ParentName = ""
		job, _, err := ensureImportJob(ctx, c, testScheme(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		if job.Labels[common.LabelKeyParent] != "parent" {
			t.Errorf("parent label = %q", job.Labels[common.LabelKeyParent])
		}
	})

	t.Run("stamps the import-job label on the Job, pod template, and runner ConfigMap", func(t *testing.T) {
		// Literal strings on purpose: a change to the constant or the value
		// must fail here, since lifecycle gating and drain depend on it.
		c, cfg, db := importJobFixture(t)
		job, _, err := ensureImportJob(ctx, c, testScheme(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"superset.apache.org/import-child":    "db",
			"superset.apache.org/import-kind":     "database",
			"superset.apache.org/import-version":  "v1",
			"superset.apache.org/parent":          "parent",
			"superset.apache.org/import-checksum": "aaaaaaaaaa",
			"superset.apache.org/import-job":      "true",
		}
		for _, got := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
			for k, v := range want {
				if got[k] != v {
					t.Errorf("label[%q] = %q, want %q", k, got[k], v)
				}
			}
		}
		cm := &corev1.ConfigMap{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: stableImportConfigMapName(db, "Database", cfg.Checksum)}, cm); err != nil {
			t.Fatal(err)
		}
		for k, v := range want {
			if cm.Labels[k] != v {
				t.Errorf("runner ConfigMap label[%q] = %q, want %q", k, cm.Labels[k], v)
			}
		}
	})

	t.Run("lifecycle of one Job", func(t *testing.T) {
		c, cfg, db := importJobFixture(t)
		scheme := testScheme(t)
		key := types.NamespacedName{Namespace: "default", Name: stableImportJobName(db, "Database")}

		job, state, err := ensureImportJob(ctx, c, scheme, cfg)
		if err != nil || state != importJobCreated {
			t.Fatalf("first call = (%v, %v)", state, err)
		}
		if job.Name != key.Name || len(job.OwnerReferences) != 1 || job.OwnerReferences[0].Name != "db" {
			t.Errorf("job not named/owned as expected: %s %v", job.Name, job.OwnerReferences)
		}
		cm := &corev1.ConfigMap{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: stableImportConfigMapName(db, "Database", cfg.Checksum)}, cm); err != nil {
			t.Fatalf("runner ConfigMap not created: %v", err)
		}
		if cm.Data["superset_import_runner.py"] != ImportRunnerScript {
			t.Error("runner ConfigMap does not contain the embedded script")
		}

		if _, state, _ = ensureImportJob(ctx, c, scheme, cfg); state != importJobPending {
			t.Errorf("state = %v, want Pending", state)
		}
		setImportJobStatus(t, c, key, func(s *batchv1.JobStatus) { s.Active = 1 })
		if _, state, _ = ensureImportJob(ctx, c, scheme, cfg); state != importJobRunning {
			t.Errorf("state = %v, want Running", state)
		}
		setImportJobStatus(t, c, key, func(s *batchv1.JobStatus) {
			s.Active = 0
			s.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		})
		if _, state, _ = ensureImportJob(ctx, c, scheme, cfg); state != importJobSucceeded {
			t.Errorf("state = %v, want Succeeded", state)
		}
		setImportJobStatus(t, c, key, func(s *batchv1.JobStatus) {
			s.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		})
		if _, state, _ = ensureImportJob(ctx, c, scheme, cfg); state != importJobFailed {
			t.Errorf("state = %v, want Failed", state)
		}
	})

	t.Run("changed checksum deletes the stale Job", func(t *testing.T) {
		c, cfg, db := importJobFixture(t)
		scheme := testScheme(t)
		if _, _, err := ensureImportJob(ctx, c, scheme, cfg); err != nil {
			t.Fatal(err)
		}
		cfg.Checksum = "sha256:bbbbbbbbbbbbbbbb"
		_, state, err := ensureImportJob(ctx, c, scheme, cfg)
		if err != nil || state != importJobStale {
			t.Fatalf("call = (%v, %v), want Stale", state, err)
		}
		err = c.Get(ctx, types.NamespacedName{Namespace: "default", Name: stableImportJobName(db, "Database")}, &batchv1.Job{})
		if !apierrors.IsNotFound(err) {
			t.Errorf("stale Job should be deleted, Get error = %v", err)
		}
		// With the Job gone, the next call creates its replacement.
		if _, state, _ = ensureImportJob(ctx, c, scheme, cfg); state != importJobCreated {
			t.Errorf("state = %v, want Created", state)
		}
	})

	t.Run("Job being deleted is reported stale", func(t *testing.T) {
		c, cfg, db := importJobFixture(t)
		now := metav1.Now()
		existing := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: stableImportJobName(db, "Database"), Namespace: "default",
			DeletionTimestamp: &now, Finalizers: []string{"foregroundDeletion"},
		}}
		if err := c.Create(ctx, existing); err != nil {
			t.Fatal(err)
		}
		if _, state, err := ensureImportJob(ctx, c, testScheme(t), cfg); err != nil || state != importJobStale {
			t.Errorf("call = (%v, %v), want Stale", state, err)
		}
	})

	t.Run("obsolete runner ConfigMaps are removed on create", func(t *testing.T) {
		old := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: "old-script", Namespace: "default",
			Labels: map[string]string{"superset.apache.org/import-child": "db"},
		}}
		unrelated := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "unrelated", Namespace: "default"}}
		c, cfg, db := importJobFixture(t, old, unrelated)

		if _, _, err := ensureImportJob(ctx, c, testScheme(t), cfg); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(old), &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
			t.Errorf("obsolete ConfigMap should be deleted, Get error = %v", err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(unrelated), &corev1.ConfigMap{}); err != nil {
			t.Errorf("unrelated ConfigMap must survive: %v", err)
		}
		current := types.NamespacedName{Namespace: "default", Name: stableImportConfigMapName(db, "Database", cfg.Checksum)}
		if err := c.Get(ctx, current, &corev1.ConfigMap{}); err != nil {
			t.Errorf("current ConfigMap must survive: %v", err)
		}
	})

	t.Run("drifted runner ConfigMap is refreshed", func(t *testing.T) {
		c, cfg, db := importJobFixture(t)
		drifted := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: stableImportConfigMapName(db, "Database", cfg.Checksum), Namespace: "default"},
			Data:       map[string]string{"superset_import_runner.py": "stale"},
		}
		if err := c.Create(ctx, drifted); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ensureImportJob(ctx, c, testScheme(t), cfg); err != nil {
			t.Fatal(err)
		}
		got := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(drifted), got); err != nil {
			t.Fatal(err)
		}
		if got.Data["superset_import_runner.py"] != ImportRunnerScript {
			t.Error("runner ConfigMap should be rewritten with the embedded script")
		}
	})
}
