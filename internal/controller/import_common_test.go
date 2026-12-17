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
	"fmt"
	"regexp"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

// importTestParent returns a fully reconciled Superset (Available and
// LifecycleComplete at the current generation) and its web-server Service.
func importTestParent(name string) (*supersetv1alpha1.Superset, *corev1.Service) {
	parent := &supersetv1alpha1.Superset{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Generation: 1},
		Spec:       minimalSupersetSpec(),
		Status: supersetv1alpha1.SupersetStatus{
			ObservedGeneration: 1,
			Conditions: []metav1.Condition{
				{Type: supersetv1alpha1.ConditionTypeAvailable, Status: metav1.ConditionTrue, Reason: "Ready", ObservedGeneration: 1},
				{Type: supersetv1alpha1.ConditionTypeLifecycleComplete, Status: metav1.ConditionTrue, Reason: "Complete", ObservedGeneration: 1},
			},
		},
	}
	svcName, _ := webServerServiceRef(parent)
	return parent, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svcName, Namespace: "default"}}
}

func importTestSelector(name, key string) corev1.SecretKeySelector {
	return corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key}
}

func TestConditionHelpers(t *testing.T) {
	conds := []metav1.Condition{{Type: "Available", Status: metav1.ConditionTrue, ObservedGeneration: 3}}

	if !conditionTrue(conds, "Available") {
		t.Error("conditionTrue should be true for a True condition")
	}
	if conditionTrue(conds, "Missing") {
		t.Error("conditionTrue should be false for a missing condition")
	}
	if conditionTrue([]metav1.Condition{{Type: "Available", Status: metav1.ConditionFalse}}, "Available") {
		t.Error("conditionTrue should be false for a False condition")
	}
	if !conditionObserved(conds, "Available", 3) {
		t.Error("conditionObserved should match the same generation")
	}
	if conditionObserved(conds, "Available", 4) {
		t.Error("conditionObserved should reject a stale generation")
	}
	if conditionObserved(nil, "Available", 0) {
		t.Error("conditionObserved should be false for a missing condition")
	}
}

func TestJobCompleteOrFailed(t *testing.T) {
	cases := map[string]struct {
		conds []batchv1.JobCondition
		want  bool
	}{
		"no conditions": {nil, false},
		"complete":      {[]batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}, true},
		"failed":        {[]batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}, true},
		"suspended":     {[]batchv1.JobCondition{{Type: batchv1.JobSuspended, Status: corev1.ConditionTrue}}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			job := &batchv1.Job{Status: batchv1.JobStatus{Conditions: tc.conds}}
			if got := jobCompleteOrFailed(job); got != tc.want {
				t.Errorf("jobCompleteOrFailed = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCheckParentReady(t *testing.T) {
	ref := &supersetv1alpha1.SupersetRef{Name: "parent"}
	child := &supersetv1alpha1.SupersetDatabase{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"}}
	now := metav1.Now()
	importJobLabels := func() map[string]string {
		return map[string]string{
			common.LabelKeyParent:                "parent",
			"superset.apache.org/import-child":   "db",
			"superset.apache.org/import-kind":    "database",
			"superset.apache.org/import-job":     "true",
			"superset.apache.org/import-version": "v1",
		}
	}

	cases := []struct {
		name      string
		ref       *supersetv1alpha1.SupersetRef
		mutate    func(*supersetv1alpha1.Superset)
		noParent  bool
		noService bool
		extra     []client.Object
		want      string
	}{
		{name: "nil ref", ref: nil, want: "ParentNotFound"},
		{name: "empty ref name", ref: &supersetv1alpha1.SupersetRef{}, want: "ParentNotFound"},
		{name: "parent missing", ref: ref, noParent: true, want: "ParentNotFound"},
		{name: "suspended", ref: ref, want: "ParentSuspended", mutate: func(p *supersetv1alpha1.Superset) { p.Spec.Suspend = new(true) }},
		{name: "not available", ref: ref, want: "ParentUnavailable", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Conditions[0].Status = metav1.ConditionFalse
		}},
		{name: "available condition is stale", ref: ref, want: "ParentUnavailable", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Conditions[0].ObservedGeneration = 0
		}},
		{name: "status generation is stale", ref: ref, want: "ParentUnavailable", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.ObservedGeneration = 0
		}},
		{name: "lifecycle incomplete", ref: ref, want: "ParentLifecycleIncomplete", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Conditions[1].Status = metav1.ConditionFalse
		}},
		{name: "lifecycle blocked", ref: ref, want: "ParentLifecycleBlocked", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{Phase: supersetv1alpha1.LifecyclePhaseBlocked}
		}},
		{name: "lifecycle awaiting approval", ref: ref, want: "ParentLifecycleBlocked", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{Phase: supersetv1alpha1.LifecyclePhaseAwaitingApproval}
		}},
		{name: "lifecycle job running", ref: ref, want: "ParentLifecycleRunning", extra: []client.Object{
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "parent-migrate", Namespace: "default", Labels: map[string]string{
				common.LabelKeyParent: "parent", common.LabelKeyInitTask: "migrate",
			}}},
		}},
		{name: "finished lifecycle job is ignored", ref: ref, want: "", extra: []client.Object{
			&batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "parent-migrate", Namespace: "default", Labels: map[string]string{
					common.LabelKeyParent: "parent", common.LabelKeyInitTask: "migrate",
				}},
				Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}},
			},
		}},
		// Regression: an import Job being foreground-deleted (checksum change or
		// failed-retry replacement) must not block every child of the parent.
		{name: "deleting import job is ignored", ref: ref, want: "", extra: []client.Object{
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "db-database-0123456789", Namespace: "default",
				DeletionTimestamp: &now, Finalizers: []string{"foregroundDeletion"},
				Labels: importJobLabels(),
			}},
		}},
		{name: "running import job is ignored", ref: ref, want: "", extra: []client.Object{
			&batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "db-database-0123456789", Namespace: "default", Labels: importJobLabels()},
				Status:     batchv1.JobStatus{Active: 1},
			},
		}},
		{name: "deleting lifecycle job is ignored", ref: ref, want: "", extra: []client.Object{
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "parent-migrate", Namespace: "default",
				DeletionTimestamp: &now, Finalizers: []string{"foregroundDeletion"},
				Labels: map[string]string{common.LabelKeyParent: "parent", common.LabelKeyInitTask: "migrate"},
			}},
		}},
		{name: "lifecycle job for an already-completed attempt is ignored", ref: ref, want: "", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{
				LastCompletedChecksums: map[string]string{"migrate": "sha256:done"},
			}
		}, extra: []client.Object{
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "parent-migrate", Namespace: "default",
				Annotations: map[string]string{common.AnnotationConfigChecksum: "sha256:done"},
				Labels:      map[string]string{common.LabelKeyParent: "parent", common.LabelKeyInitTask: "migrate"},
			}},
		}},
		{name: "lifecycle job with an unfinished checksum still blocks", ref: ref, want: "ParentLifecycleRunning", mutate: func(p *supersetv1alpha1.Superset) {
			p.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{
				LastCompletedChecksums: map[string]string{"migrate": "sha256:done"},
			}
		}, extra: []client.Object{
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "parent-migrate", Namespace: "default",
				Annotations: map[string]string{common.AnnotationConfigChecksum: "sha256:new"},
				Labels:      map[string]string{common.LabelKeyParent: "parent", common.LabelKeyInitTask: "migrate"},
			}},
		}},
		{name: "web server not configured", ref: ref, want: "WebServerNotConfigured", mutate: func(p *supersetv1alpha1.Superset) {
			p.Spec.WebServer = nil
		}},
		{name: "web server service missing", ref: ref, noService: true, want: "WebServerServiceNotFound"},
		{name: "ready", ref: ref, want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := testScheme(t)
			parent, svc := importTestParent("parent")
			if tc.mutate != nil {
				tc.mutate(parent)
			}
			objs := append([]client.Object{}, tc.extra...)
			if !tc.noParent {
				objs = append(objs, parent)
			}
			if !tc.noService && parent.Spec.WebServer != nil {
				objs = append(objs, svc)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()

			got, reason, err := checkParentReady(context.Background(), c, child, tc.ref)
			if err != nil {
				t.Fatalf("checkParentReady error: %v", err)
			}
			if reason != tc.want {
				t.Fatalf("reason = %q, want %q", reason, tc.want)
			}
			if tc.want != "" {
				if got != nil {
					t.Errorf("expected nil result while waiting, got %+v", got)
				}
				return
			}
			svcName, port := webServerServiceRef(parent)
			if wantURL := fmt.Sprintf("http://%s:%d", svcName, port); got.URL != wantURL {
				t.Errorf("URL = %q, want %q", got.URL, wantURL)
			}
			if got.Image != "apache/superset:latest" || got.Version != "latest" {
				t.Errorf("image/version = %q/%q, want apache/superset:latest/latest", got.Image, got.Version)
			}
		})
	}
}

func TestPersistUUIDIfMissing(t *testing.T) {
	uuidRe := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	ctx := context.Background()

	t.Run("database generates a stable v4 UUID once", func(t *testing.T) {
		db := &supersetv1alpha1.SupersetDatabase{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"}}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(db).
			WithStatusSubresource(&supersetv1alpha1.SupersetDatabase{}).Build()

		added, err := persistUUIDIfMissing(ctx, c, db)
		if err != nil || !added {
			t.Fatalf("first call = (%v, %v), want (true, nil)", added, err)
		}
		stored := &supersetv1alpha1.SupersetDatabase{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(db), stored); err != nil {
			t.Fatal(err)
		}
		if stored.Status.UUID == nil || !uuidRe.MatchString(*stored.Status.UUID) {
			t.Fatalf("stored UUID %v is not a v4 UUID", stored.Status.UUID)
		}
		first := *stored.Status.UUID

		added, err = persistUUIDIfMissing(ctx, c, stored)
		if err != nil || added {
			t.Fatalf("second call = (%v, %v), want (false, nil)", added, err)
		}
		if *stored.Status.UUID != first {
			t.Errorf("UUID changed from %q to %q", first, *stored.Status.UUID)
		}
	})

	t.Run("dataset generates a UUID", func(t *testing.T) {
		ds := &supersetv1alpha1.SupersetDataset{ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "default"}}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(ds).
			WithStatusSubresource(&supersetv1alpha1.SupersetDataset{}).Build()
		if added, err := persistUUIDIfMissing(ctx, c, ds); err != nil || !added {
			t.Fatalf("call = (%v, %v), want (true, nil)", added, err)
		}
		if ds.Status.UUID == nil || !uuidRe.MatchString(*ds.Status.UUID) {
			t.Errorf("UUID %v is not a v4 UUID", ds.Status.UUID)
		}
	})

	t.Run("existing UUID is preserved", func(t *testing.T) {
		existing := "11111111-1111-4111-8111-111111111111"
		db := &supersetv1alpha1.SupersetDatabase{
			ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"},
			Status:     supersetv1alpha1.SupersetDatabaseStatus{UUID: &existing},
		}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(db).
			WithStatusSubresource(&supersetv1alpha1.SupersetDatabase{}).Build()
		if added, err := persistUUIDIfMissing(ctx, c, db); err != nil || added {
			t.Fatalf("call = (%v, %v), want (false, nil)", added, err)
		}
		if *db.Status.UUID != existing {
			t.Errorf("UUID overwritten: %q", *db.Status.UUID)
		}
	})

	t.Run("unsupported type is rejected", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
		if _, err := persistUUIDIfMissing(ctx, c, &corev1.ConfigMap{}); err == nil {
			t.Error("expected an error for an unsupported resource type")
		}
	})
}

func TestSecretSelectorEnv(t *testing.T) {
	sel := importTestSelector("creds", "password")
	env := secretSelectorEnv("DB_PASSWORD", &sel)

	if env.Name != "DB_PASSWORD" || env.Value != "" {
		t.Errorf("unexpected env %+v", env)
	}
	ref := env.ValueFrom.SecretKeyRef
	if ref == nil || ref.Name != "creds" || ref.Key != "password" {
		t.Fatalf("unexpected SecretKeyRef %+v", ref)
	}
	if ref == &sel {
		t.Error("SecretKeyRef must be a copy of the selector")
	}
}
