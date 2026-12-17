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
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

func importTestClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&supersetv1alpha1.SupersetDatabase{}, &supersetv1alpha1.SupersetDataset{}, &supersetv1alpha1.Superset{}).
		WithIndex(&supersetv1alpha1.SupersetDatabase{}, databaseSupersetIndex, func(o client.Object) []string {
			return []string{o.(*supersetv1alpha1.SupersetDatabase).Spec.SupersetRef.Name}
		}).
		WithIndex(&supersetv1alpha1.SupersetDataset{}, databaseSupersetIndex, func(o client.Object) []string {
			return []string{o.(*supersetv1alpha1.SupersetDataset).Spec.SupersetRef.Name}
		}).
		Build()
}

func requireAvailable(t *testing.T, conds []metav1.Condition, status metav1.ConditionStatus, reason string) {
	t.Helper()
	c := meta.FindStatusCondition(conds, supersetv1alpha1.ConditionTypeAvailable)
	if c == nil {
		t.Fatalf("Available condition missing, want %s/%s", status, reason)
	}
	if c.Status != status || c.Reason != reason {
		t.Errorf("Available = %s/%s, want %s/%s", c.Status, c.Reason, status, reason)
	}
}

func finishImportJob(t *testing.T, c client.Client, key types.NamespacedName, condition batchv1.JobConditionType) {
	t.Helper()
	job := &batchv1.Job{}
	if err := c.Get(context.Background(), key, job); err != nil {
		t.Fatal(err)
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), job); err != nil {
		t.Fatal(err)
	}
}

func databaseFixture() *supersetv1alpha1.SupersetDatabase {
	db := importTestDatabase()
	db.Generation = 1
	return db
}

func TestSupersetDatabaseReconcile(t *testing.T) {
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "db"}}
	newReconciler := func(t *testing.T, objs ...client.Object) (*SupersetDatabaseReconciler, client.Client) {
		c := importTestClient(t, objs...)
		return &SupersetDatabaseReconciler{Client: c, Scheme: testScheme(t)}, c
	}
	get := func(t *testing.T, c client.Client) *supersetv1alpha1.SupersetDatabase {
		db := &supersetv1alpha1.SupersetDatabase{}
		if err := c.Get(ctx, req.NamespacedName, db); err != nil {
			t.Fatal(err)
		}
		return db
	}

	t.Run("missing resource is a no-op", func(t *testing.T) {
		r, _ := newReconciler(t)
		res, err := r.Reconcile(ctx, req)
		if err != nil || res != (ctrl.Result{}) {
			t.Errorf("Reconcile = (%+v, %v), want empty result", res, err)
		}
	})

	t.Run("waits for a missing parent", func(t *testing.T) {
		r, c := newReconciler(t, databaseFixture())
		res, err := r.Reconcile(ctx, req)
		if err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile = (%+v, %v), want requeue after %s", res, err, importRequeueInterval)
		}
		db := get(t, c)
		requireAvailable(t, db.Status.Conditions, metav1.ConditionFalse, "ParentNotFound")
		if db.Status.ObservedGeneration != 1 {
			t.Errorf("observedGeneration = %d, want 1", db.Status.ObservedGeneration)
		}
	})

	t.Run("persists a UUID before creating any Job", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		db := databaseFixture()
		db.Status.UUID = nil
		r, c := newReconciler(t, parent, svc, db)

		res, err := r.Reconcile(ctx, req)
		if err != nil || !res.Requeue {
			t.Fatalf("Reconcile = (%+v, %v), want Requeue", res, err)
		}
		if got := get(t, c); got.Status.UUID == nil || *got.Status.UUID == "" {
			t.Error("UUID should be persisted")
		}
		jobs := &batchv1.JobList{}
		if err := c.List(ctx, jobs); err != nil || len(jobs.Items) != 0 {
			t.Errorf("no Job should exist yet, got %d (err %v)", len(jobs.Items), err)
		}
	})

	t.Run("creates the Job, then marks Available on success", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		r, c := newReconciler(t, parent, svc, databaseFixture())

		res, err := r.Reconcile(ctx, req)
		if err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		db := get(t, c)
		requireAvailable(t, db.Status.Conditions, metav1.ConditionFalse, string(importJobCreated))
		if db.Status.JobName == "" || db.Status.Checksum == "" {
			t.Fatalf("job name/checksum not recorded: %+v", db.Status)
		}
		jobKey := types.NamespacedName{Namespace: "default", Name: db.Status.JobName}

		finishImportJob(t, c, jobKey, batchv1.JobComplete)
		if res, err = r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("Reconcile after success = (%+v, %v)", res, err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionTrue, "Imported")

		// An already-imported, unchanged database does not create new work.
		if res, err = r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("steady-state Reconcile = (%+v, %v)", res, err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionTrue, "Imported")

		// Rotating a referenced Secret and advancing trigger requests another import.
		before := get(t, c).Status.Checksum
		rotated := get(t, c)
		rotated.Spec.Trigger = new("credential-rotation-1")
		if err := c.Update(ctx, rotated); err != nil { t.Fatal(err) }
		if res, err = r.Reconcile(ctx, req); err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile after trigger change = (%+v, %v)", res, err)
		}
		if res, err = r.Reconcile(ctx, req); err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile to create rotated import = (%+v, %v)", res, err)
		}
		after := get(t, c)
		job := &batchv1.Job{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: after.Status.JobName}, job); err != nil {
			t.Fatal(err)
		}
		if after.Status.Checksum == before || job.Annotations["superset.apache.org/import-checksum"] != after.Status.Checksum {
			t.Fatalf("trigger did not create a new import checksum: before %q, status %q, Job %q", before, after.Status.Checksum, job.Annotations["superset.apache.org/import-checksum"])
		}
	})

	t.Run("counts a failed Job once and deletes it for retry", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		r, c := newReconciler(t, parent, svc, databaseFixture())
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		jobKey := types.NamespacedName{Namespace: "default", Name: get(t, c).Status.JobName}

		finishImportJob(t, c, jobKey, batchv1.JobFailed)
		res, err := r.Reconcile(ctx, req)
		if err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		db := get(t, c)
		requireAvailable(t, db.Status.Conditions, metav1.ConditionFalse, "ImportFailed")
		if db.Status.RetryCount != 1 {
			t.Errorf("retryCount = %d, want 1", db.Status.RetryCount)
		}
		if err := c.Get(ctx, jobKey, &batchv1.Job{}); !apierrors.IsNotFound(err) {
			t.Errorf("failed Job should be deleted for retry, Get error = %v", err)
		}
	})

	t.Run("stops after retries are exhausted", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		db := databaseFixture()
		db.Status.RetryCount = maxImportRetries
		r, c := newReconciler(t, parent, svc, db)

		if res, err := r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "RetriesExhausted")
		jobs := &batchv1.JobList{}
		if err := c.List(ctx, jobs); err != nil || len(jobs.Items) != 0 {
			t.Errorf("no Job expected, got %d", len(jobs.Items))
		}
	})

	t.Run("reports an invalid spec", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		db := databaseFixture()
		db.Spec.URIFrom = nil
		r, c := newReconciler(t, parent, svc, db)

		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "InvalidSpec")
	})

	t.Run("detects a conflicting display name", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		other := databaseFixture()
		other.Name = "other-db"
		other.Status.UUID = new("other-uuid")
		r, c := newReconciler(t, parent, svc, databaseFixture(), other)

		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "Conflict")
	})

	t.Run("ignores deleting resources", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		now := metav1.Now()
		db := databaseFixture()
		db.DeletionTimestamp = &now
		db.Finalizers = []string{"test/hold"}
		r, c := newReconciler(t, parent, svc, db)

		if res, err := r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		if len(get(t, c).Status.Conditions) != 0 {
			t.Error("deleting resource should not be touched")
		}
	})
}

func TestDatabaseConflict(t *testing.T) {
	ctx := context.Background()
	mk := func(name, display, uuid string, deleting bool) *supersetv1alpha1.SupersetDatabase {
		db := databaseFixture()
		db.Name, db.Spec.Name, db.Status.UUID = name, display, new(uuid)
		if deleting {
			now := metav1.Now()
			db.DeletionTimestamp, db.Finalizers = &now, []string{"test/hold"}
		}
		return db
	}
	cases := map[string]struct {
		other *supersetv1alpha1.SupersetDatabase
		want  bool
	}{
		"same display name":           {mk("b", "analytics", "u2", false), true},
		"same UUID":                   {mk("b", "different", "u1", false), true},
		"distinct":                    {mk("b", "different", "u2", false), false},
		"conflicting one is deleting": {mk("b", "analytics", "u2", true), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			current := mk("a", "analytics", "u1", false)
			c := importTestClient(t, current, tc.other)
			r := &SupersetDatabaseReconciler{Client: c, Scheme: testScheme(t)}
			got, err := r.databaseConflict(ctx, current)
			if err != nil || got != tc.want {
				t.Errorf("databaseConflict = (%v, %v), want %v", got, err, tc.want)
			}
		})
	}
}

func datasetFixture() *supersetv1alpha1.SupersetDataset {
	ds := importTestDataset()
	ds.Generation = 1
	return ds
}

// readyDatabase is a SupersetDatabase that has finished importing.
func readyDatabase() *supersetv1alpha1.SupersetDatabase {
	db := databaseFixture()
	db.Status.ObservedGeneration = 1
	db.Status.Checksum = "sha256:db"
	db.Status.Conditions = []metav1.Condition{
		{Type: supersetv1alpha1.ConditionTypeAvailable, Status: metav1.ConditionTrue, Reason: "Imported", ObservedGeneration: 1},
	}
	return db
}

func TestSupersetDatasetReconcile(t *testing.T) {
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "ds"}}
	newReconciler := func(t *testing.T, objs ...client.Object) (*SupersetDatasetReconciler, client.Client) {
		c := importTestClient(t, objs...)
		return &SupersetDatasetReconciler{Client: c, Scheme: testScheme(t)}, c
	}
	get := func(t *testing.T, c client.Client) *supersetv1alpha1.SupersetDataset {
		ds := &supersetv1alpha1.SupersetDataset{}
		if err := c.Get(ctx, req.NamespacedName, ds); err != nil {
			t.Fatal(err)
		}
		return ds
	}

	t.Run("missing resource is a no-op", func(t *testing.T) {
		r, _ := newReconciler(t)
		if res, err := r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Errorf("Reconcile = (%+v, %v)", res, err)
		}
	})

	t.Run("waits for the parent", func(t *testing.T) {
		r, c := newReconciler(t, datasetFixture())
		res, err := r.Reconcile(ctx, req)
		if err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "ParentNotFound")
	})

	t.Run("referenced database", func(t *testing.T) {
		cases := map[string]struct {
			database func() *supersetv1alpha1.SupersetDatabase
			want     string
		}{
			"missing": {nil, "DatabaseNotFound"},
			"belongs to another Superset": {func() *supersetv1alpha1.SupersetDatabase {
				db := readyDatabase()
				db.Spec.SupersetRef.Name = "someone-else"
				return db
			}, "DatabaseNotFound"},
			"not yet available": {func() *supersetv1alpha1.SupersetDatabase {
				db := readyDatabase()
				db.Status.Conditions[0].Status = metav1.ConditionFalse
				return db
			}, "DatabaseUnavailable"},
			"stale generation": {func() *supersetv1alpha1.SupersetDatabase {
				db := readyDatabase()
				db.Status.ObservedGeneration = 0
				return db
			}, "DatabaseUnavailable"},
			"no UUID": {func() *supersetv1alpha1.SupersetDatabase {
				db := readyDatabase()
				db.Status.UUID = nil
				return db
			}, "DatabaseUnavailable"},
			"no checksum": {func() *supersetv1alpha1.SupersetDatabase {
				db := readyDatabase()
				db.Status.Checksum = ""
				return db
			}, "DatabaseUnavailable"},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				parent, svc := importTestParent("parent")
				objs := []client.Object{parent, svc, datasetFixture()}
				if tc.database != nil {
					objs = append(objs, tc.database())
				}
				r, c := newReconciler(t, objs...)
				res, err := r.Reconcile(ctx, req)
				if err != nil || res.RequeueAfter != importRequeueInterval {
					t.Fatalf("Reconcile = (%+v, %v)", res, err)
				}
				requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, tc.want)
			})
		}
	})

	t.Run("persists a UUID before creating any Job", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		ds := datasetFixture()
		ds.Status.UUID = nil
		r, c := newReconciler(t, parent, svc, readyDatabase(), ds)
		res, err := r.Reconcile(ctx, req)
		if err != nil || !res.Requeue {
			t.Fatalf("Reconcile = (%+v, %v), want Requeue", res, err)
		}
		if got := get(t, c); got.Status.UUID == nil || *got.Status.UUID == "" {
			t.Error("UUID should be persisted")
		}
	})

	t.Run("creates the Job, then marks Available on success", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		r, c := newReconciler(t, parent, svc, readyDatabase(), datasetFixture())

		if res, err := r.Reconcile(ctx, req); err != nil || res.RequeueAfter != importRequeueInterval {
			t.Fatalf("Reconcile = (%+v, %v)", res, err)
		}
		ds := get(t, c)
		requireAvailable(t, ds.Status.Conditions, metav1.ConditionFalse, string(importJobCreated))
		if ds.Status.JobName == "" || ds.Status.Checksum == "" {
			t.Fatalf("job name/checksum not recorded: %+v", ds.Status)
		}

		finishImportJob(t, c, types.NamespacedName{Namespace: "default", Name: ds.Status.JobName}, batchv1.JobComplete)
		if res, err := r.Reconcile(ctx, req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("Reconcile after success = (%+v, %v)", res, err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionTrue, "Imported")
	})

	t.Run("records a failed Job and retries", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		r, c := newReconciler(t, parent, svc, readyDatabase(), datasetFixture())
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		jobKey := types.NamespacedName{Namespace: "default", Name: get(t, c).Status.JobName}
		finishImportJob(t, c, jobKey, batchv1.JobFailed)

		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		ds := get(t, c)
		requireAvailable(t, ds.Status.Conditions, metav1.ConditionFalse, "ImportFailed")
		if ds.Status.RetryCount != 1 {
			t.Errorf("retryCount = %d, want 1", ds.Status.RetryCount)
		}
		if err := c.Get(ctx, jobKey, &batchv1.Job{}); !apierrors.IsNotFound(err) {
			t.Errorf("failed Job should be deleted, Get error = %v", err)
		}
	})

	t.Run("stops after retries are exhausted", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		ds := datasetFixture()
		ds.Status.RetryCount = maxImportRetries
		r, c := newReconciler(t, parent, svc, readyDatabase(), ds)
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "RetriesExhausted")
	})

	t.Run("reports an invalid spec", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		ds := datasetFixture()
		ds.Spec.TableName = ""
		r, c := newReconciler(t, parent, svc, readyDatabase(), ds)
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "InvalidSpec")
	})

	t.Run("detects a conflicting table name", func(t *testing.T) {
		parent, svc := importTestParent("parent")
		other := datasetFixture()
		other.Name = "other-ds"
		other.Status.UUID = new("other-uuid")
		r, c := newReconciler(t, parent, svc, readyDatabase(), datasetFixture(), other)
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		requireAvailable(t, get(t, c).Status.Conditions, metav1.ConditionFalse, "Conflict")
	})
}
