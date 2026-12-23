/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
*/

package controller

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

const databaseReferenceIndex = "spec.databaseRef.name"

// SupersetDatasetReconciler imports SupersetDataset resources into Superset.
type SupersetDatasetReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
	Now      func() time.Time
}

// +kubebuilder:rbac:groups=superset.apache.org,resources=supersetdatasets,verbs=get;list;watch
// +kubebuilder:rbac:groups=superset.apache.org,resources=supersetdatasets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=superset.apache.org,resources=supersetdatabases,verbs=get;list;watch

func (r *SupersetDatasetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	dataset := &supersetv1alpha1.SupersetDataset{}
	if err := r.Get(ctx, req.NamespacedName, dataset); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	original := dataset.DeepCopy()
	if dataset.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}
	setAvailable := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(&dataset.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, status, reason, message, dataset.Generation)
	}
	finish := func(result ctrl.Result) (ctrl.Result, error) {
		dataset.Status.ObservedGeneration = dataset.Generation
		return result, patchStatusIfChanged(ctx, r.Client, dataset, original, original.Status, dataset.Status)
	}

	parent, waitReason, err := checkParentReady(ctx, r.Client, dataset, &dataset.Spec.SupersetRef)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waitReason != "" {
		setAvailable(metav1.ConditionFalse, waitReason, "Waiting for the referenced Superset to be ready")
		return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
	}
	database := &supersetv1alpha1.SupersetDatabase{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: dataset.Namespace, Name: dataset.Spec.DatabaseRef.Name}, database); err != nil {
		if apierrors.IsNotFound(err) {
			setAvailable(metav1.ConditionFalse, "DatabaseNotFound", "Referenced SupersetDatabase does not exist")
			return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
		}
		return ctrl.Result{}, err
	}
	if database.DeletionTimestamp != nil || database.Spec.SupersetRef.Name != dataset.Spec.SupersetRef.Name {
		setAvailable(metav1.ConditionFalse, "DatabaseNotFound", "Referenced database is deleting or belongs to a different Superset")
		return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
	}
	if !conditionTrue(database.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) || !conditionObserved(database.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, database.Generation) || database.Status.ObservedGeneration != database.Generation || database.Status.UUID == nil || database.Status.Checksum == "" {
		setAvailable(metav1.ConditionFalse, "DatabaseUnavailable", "Waiting for the referenced database import to complete")
		return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
	}
	if added, err := persistUUIDIfMissing(ctx, r.Client, dataset); err != nil {
		return ctrl.Result{}, err
	} else if added {
		return ctrl.Result{Requeue: true}, nil
	}
	if conflict, err := r.datasetConflict(ctx, dataset, database); err != nil {
		return ctrl.Result{}, err
	} else if conflict {
		setAvailable(metav1.ConditionFalse, "Conflict", "Another SupersetDataset claims this database, catalog, schema, table, or UUID")
		return finish(ctrl.Result{})
	}
	input, err := buildDatasetImportInput(dataset, database, parent.Parent, parent.URL)
	if err != nil {
		setAvailable(metav1.ConditionFalse, "InvalidSpec", err.Error())
		return finish(ctrl.Result{})
	}
	// Re-import is driven by the child spec, its stable UUID, the parent
	// name, the runner script, and the referenced database's UUID and
	// checksum (the cascade vector). Parent generation and the
	// web-server image are deliberately excluded so parent edits and
	// image upgrades do not re-import (and overwrite) already imported
	// assets.
	checksum := importChecksum(struct {
		Spec                                 any
		UUID, DatabaseUUID, DatabaseChecksum string
		Parent                               types.NamespacedName
		Script                               string
	}{dataset.Spec, *dataset.Status.UUID, *database.Status.UUID, database.Status.Checksum, types.NamespacedName{Namespace: parent.Parent.Namespace, Name: parent.Parent.Name}, ImportRunnerScript})
	if dataset.Status.Checksum == checksum && dataset.Status.ObservedGeneration == dataset.Generation && conditionTrue(dataset.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) {
		setAvailable(metav1.ConditionTrue, "Imported", "Dataset is registered in Superset")
		return finish(ctrl.Result{})
	}
	// A failure classified as a client-side configuration error or an identity
	// collision is terminal for this checksum (noRetryFailureRecorded): the
	// failed Job is kept and the retry counter untouched. The guard must sit
	// ahead of the retry reset below because the failing checksum was recorded
	// in the status before the Job failed, so it matches here. This matters
	// once the Job's 1h TTL garbage-collects it: the Owns(Job) watch fires a
	// reconcile that would otherwise recreate (and re-run) the failed import
	// forever. Recovery happens when the spec (or a dependency) changes,
	// which changes the checksum and bypasses this guard.
	if dataset.Status.Checksum == checksum && noRetryFailureRecorded(dataset.Status.Conditions) {
		return finish(ctrl.Result{})
	}
	if dataset.Status.Checksum != "" && dataset.Status.Checksum != checksum {
		dataset.Status.RetryCount = 0
	}
	if dataset.Status.RetryCount >= maxImportRetries {
		setAvailable(metav1.ConditionFalse, "RetriesExhausted", "Import retries exhausted; change the spec to retry")
		return finish(ctrl.Result{})
	}
	job, state, err := ensureImportJob(ctx, r.Client, r.Scheme, importJobConfig{Image: input.Image, Child: dataset, ParentName: parent.Parent.Name, Kind: "Dataset", Checksum: checksum, Settings: input.Settings, Secrets: input.Secrets})
	if err != nil {
		return ctrl.Result{}, err
	}
	if job != nil {
		dataset.Status.JobName = job.Name
		dataset.Status.JobUID = string(job.UID)
	}
	dataset.Status.Checksum = checksum
	switch state {
	case importJobSucceeded:
		latestParent := &supersetv1alpha1.Superset{}
		latestDatabase := &supersetv1alpha1.SupersetDatabase{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: parent.Parent.Namespace, Name: parent.Parent.Name}, latestParent); err != nil || latestParent.Generation != parent.Parent.Generation ||
			r.Get(ctx, types.NamespacedName{Namespace: database.Namespace, Name: database.Name}, latestDatabase) != nil || latestDatabase.Generation != database.Generation || latestDatabase.Status.UUID == nil || *latestDatabase.Status.UUID != *database.Status.UUID || latestDatabase.Status.Checksum != database.Status.Checksum {
			setAvailable(metav1.ConditionFalse, "DependencyChanged", "Superset or database changed during dataset import")
			return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
		}
		dataset.Status.Checksum = checksum
		dataset.Status.RetryCount = 0
		setAvailable(metav1.ConditionTrue, "Imported", "Dataset is registered in Superset")
		return finish(ctrl.Result{})
	case importJobFailed:
		// The runner records its failure class in the pod's termination
		// message. Client-side configuration errors and identity collisions
		// cannot be fixed by rerunning the same import, so they are recorded
		// without consuming a retry; the checksum recorded above arms the
		// no-retry guard on later reconciles.
		category, status := "", "unknown"
		if job != nil {
			category, status = importJobFailureDetail(ctx, r.Client, job)
		}
		switch category {
		case importFailureConfigError:
			setAvailable(metav1.ConditionFalse, reasonUnableToAccess, fmt.Sprintf("Import Job failed with a client error (HTTP %s); the Superset API rejected the import configuration, so it is not retried — fix the configuration and update the spec to retry", status))
			return finish(ctrl.Result{})
		case importFailureIdentityCollision:
			setAvailable(metav1.ConditionFalse, reasonIdentityCollision, "Import did not create the dataset: an existing Superset dataset claims this identity, so retrying is pointless — resolve the collision in Superset and update the spec to retry")
			return finish(ctrl.Result{})
		}
		previousAvailable := meta.FindStatusCondition(dataset.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable)
		failureRecorded := previousAvailable != nil && previousAvailable.Reason == "ImportFailed" && job != nil && dataset.Status.JobUID == string(job.UID)
		if !failureRecorded {
			dataset.Status.RetryCount++
		}
		setAvailable(metav1.ConditionFalse, "ImportFailed", fmt.Sprintf("Import Job failed (attempt %d of %d)", dataset.Status.RetryCount, maxImportRetries))
		dataset.Status.ObservedGeneration = dataset.Generation
		if err := patchStatusIfChanged(ctx, r.Client, dataset, original, original.Status, dataset.Status); err != nil {
			return ctrl.Result{}, err
		}
		if dataset.Status.RetryCount < maxImportRetries && job != nil {
			policy := metav1.DeletePropagationForeground
			if err := r.Delete(ctx, job, client.PropagationPolicy(policy)); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("delete failed import Job before retry: %w", err)
			}
		}
		return ctrl.Result{RequeueAfter: importRequeueInterval}, nil
	case importJobCreated, importJobPending, importJobRunning, importJobStale:
		setAvailable(metav1.ConditionFalse, string(state), "Import Job is not complete")
		return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
	default:
		return ctrl.Result{}, fmt.Errorf("unknown dataset import Job state %q", state)
	}
}

func (r *SupersetDatasetReconciler) datasetConflict(ctx context.Context, current *supersetv1alpha1.SupersetDataset, currentDatabase *supersetv1alpha1.SupersetDatabase) (bool, error) {
	list := &supersetv1alpha1.SupersetDatasetList{}
	if err := r.List(ctx, list, client.InNamespace(current.Namespace), client.MatchingFields{databaseSupersetIndex: current.Spec.SupersetRef.Name}); err != nil {
		return false, err
	}
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == current.Name || other.DeletionTimestamp != nil {
			continue
		}
		sameUUID := current.Status.UUID != nil && other.Status.UUID != nil && *other.Status.UUID == *current.Status.UUID
		if sameUUID && otherImportResourceWins(current, other) {
			return true, nil
		}
		// Superset's import identity matcher drops identity keys the incoming
		// config leaves unset, so an unset catalog or schema matches an
		// existing dataset with any value in either import order, while an
		// explicit value matches only the same value. Two datasets that could
		// resolve to the same Superset asset are therefore flagged as a
		// conflict in both directions.
		sameTable := other.Spec.TableName == current.Spec.TableName &&
			identityFieldConflict(other.Spec.Catalog, current.Spec.Catalog) &&
			identityFieldConflict(other.Spec.Schema, current.Spec.Schema)
		if !sameTable {
			continue
		}
		otherDatabaseUUID, err := r.datasetDatabaseUUID(ctx, other, currentDatabase)
		if err != nil {
			return false, err
		}
		sameDatabase := currentDatabase.Status.UUID != nil && otherDatabaseUUID == *currentDatabase.Status.UUID
		if sameDatabase && otherImportResourceWins(current, other) {
			return true, nil
		}
	}
	return false, nil
}

// identityFieldConflict reports whether two optional dataset identity fields
// would resolve to the same Superset dataset on import. Superset's import
// identity matcher drops keys the incoming config leaves unset, so an unset
// field matches any existing value in either import order, while a set field
// matches only the same value.
func identityFieldConflict(a, b *string) bool {
	if a == nil || b == nil {
		return true
	}
	return *a == *b
}

func (r *SupersetDatasetReconciler) datasetDatabaseUUID(ctx context.Context, dataset *supersetv1alpha1.SupersetDataset, currentDatabase *supersetv1alpha1.SupersetDatabase) (string, error) {
	if dataset.Spec.DatabaseRef.Name == currentDatabase.Name {
		return valueOrEmpty(currentDatabase.Status.UUID), nil
	}
	database := &supersetv1alpha1.SupersetDatabase{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: dataset.Namespace, Name: dataset.Spec.DatabaseRef.Name}, database); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("get dataset's referenced SupersetDatabase %q: %w", dataset.Spec.DatabaseRef.Name, err)
	}
	if database.Spec.SupersetRef.Name != dataset.Spec.SupersetRef.Name {
		return "", nil
	}
	return valueOrEmpty(database.Status.UUID), nil
}

func (r *SupersetDatasetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	index := mgr.GetFieldIndexer()
	if err := index.IndexField(context.Background(), &supersetv1alpha1.SupersetDataset{}, databaseSupersetIndex, func(obj client.Object) []string {
		return []string{obj.(*supersetv1alpha1.SupersetDataset).Spec.SupersetRef.Name}
	}); err != nil {
		return err
	}
	if err := index.IndexField(context.Background(), &supersetv1alpha1.SupersetDataset{}, databaseReferenceIndex, func(obj client.Object) []string {
		return []string{obj.(*supersetv1alpha1.SupersetDataset).Spec.DatabaseRef.Name}
	}); err != nil {
		return err
	}
	mapChildren := func(indexField string) handler.MapFunc {
		return func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &supersetv1alpha1.SupersetDatasetList{}
			if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace()), client.MatchingFields{indexField: obj.GetName()}); err != nil {
				return nil
			}
			requests := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				requests = append(requests, reconcile.Request{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name})
			}
			return requests
		}
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&supersetv1alpha1.SupersetDataset{}).
		Owns(&batchv1.Job{}).
		Watches(&supersetv1alpha1.Superset{}, handler.EnqueueRequestsFromMapFunc(mapChildren(databaseSupersetIndex))).
		Watches(&supersetv1alpha1.SupersetDatabase{}, handler.EnqueueRequestsFromMapFunc(mapChildren(databaseReferenceIndex))).
		Complete(r)
}
