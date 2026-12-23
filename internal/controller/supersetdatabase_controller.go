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

const (
	databaseSupersetIndex       = "spec.supersetRef.name"
	maxImportRetries      int32 = 3
)

// SupersetDatabaseReconciler imports SupersetDatabase resources into Superset.
type SupersetDatabaseReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
	Now      func() time.Time
}

// +kubebuilder:rbac:groups=superset.apache.org,resources=supersetdatabases,verbs=get;list;watch
// +kubebuilder:rbac:groups=superset.apache.org,resources=supersetdatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=superset.apache.org,resources=supersets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete

func (r *SupersetDatabaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	database := &supersetv1alpha1.SupersetDatabase{}
	if err := r.Get(ctx, req.NamespacedName, database); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	original := database.DeepCopy()
	if database.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}
	setAvailable := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(&database.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, status, reason, message, database.Generation)
	}
	finish := func(result ctrl.Result) (ctrl.Result, error) {
		database.Status.ObservedGeneration = database.Generation
		return result, patchStatusIfChanged(ctx, r.Client, database, original, original.Status, database.Status)
	}

	parent, waitReason, err := checkParentReady(ctx, r.Client, database, &database.Spec.SupersetRef)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waitReason != "" {
		setAvailable(metav1.ConditionFalse, waitReason, "Waiting for the referenced Superset to be ready")
		return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
	}
	if added, err := persistUUIDIfMissing(ctx, r.Client, database); err != nil {
		return ctrl.Result{}, err
	} else if added {
		return ctrl.Result{Requeue: true}, nil
	}
	if conflict, err := r.databaseConflict(ctx, database); err != nil {
		return ctrl.Result{}, err
	} else if conflict {
		setAvailable(metav1.ConditionFalse, "Conflict", "Another SupersetDatabase claims this display name or UUID")
		return finish(ctrl.Result{})
	}
	input, err := buildDatabaseImportInput(database, parent.Parent, parent.URL)
	if err != nil {
		setAvailable(metav1.ConditionFalse, "InvalidSpec", err.Error())
		return finish(ctrl.Result{})
	}
	// Re-import is driven by the child spec, its stable UUID, the parent
	// name, and the runner script. Parent generation and the web-server
	// image are deliberately excluded so parent edits and image upgrades
	// do not re-import (and overwrite) already imported assets.
	checksum := importChecksum(struct {
		Spec   any
		UUID   string
		Parent types.NamespacedName
		Script string
	}{database.Spec, *database.Status.UUID, types.NamespacedName{Namespace: parent.Parent.Namespace, Name: parent.Parent.Name}, ImportRunnerScript})
	if database.Status.Checksum == checksum && database.Status.ObservedGeneration == database.Generation && conditionTrue(database.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) {
		setAvailable(metav1.ConditionTrue, "Imported", "Database is registered in Superset")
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
	if database.Status.Checksum == checksum && noRetryFailureRecorded(database.Status.Conditions) {
		return finish(ctrl.Result{})
	}
	if database.Status.Checksum != "" && database.Status.Checksum != checksum {
		database.Status.RetryCount = 0
	}
	if database.Status.RetryCount >= maxImportRetries {
		setAvailable(metav1.ConditionFalse, "RetriesExhausted", "Import retries exhausted; change the spec to retry")
		return finish(ctrl.Result{})
	}
	job, state, err := ensureImportJob(ctx, r.Client, r.Scheme, importJobConfig{Image: input.Image, Child: database, ParentName: parent.Parent.Name, Kind: "Database", Checksum: checksum, Settings: input.Settings, Secrets: input.Secrets})
	if err != nil {
		return ctrl.Result{}, err
	}
	if job != nil {
		database.Status.JobName = job.Name
		database.Status.JobUID = string(job.UID)
	}
	database.Status.Checksum = checksum
	switch state {
	case importJobSucceeded:
		latest := &supersetv1alpha1.Superset{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: parent.Parent.Namespace, Name: parent.Parent.Name}, latest); err != nil || latest.Generation != parent.Parent.Generation {
			setAvailable(metav1.ConditionFalse, "ParentChanged", "Superset changed during import")
			return finish(ctrl.Result{RequeueAfter: importRequeueInterval})
		}
		database.Status.Checksum = checksum
		database.Status.RetryCount = 0
		setAvailable(metav1.ConditionTrue, "Imported", "Database is registered in Superset")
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
			setAvailable(metav1.ConditionFalse, reasonIdentityCollision, "Import did not create the database: an existing Superset database with the same name was matched and updated in place, so retrying is pointless — resolve the name collision in Superset and update the spec to retry")
			return finish(ctrl.Result{})
		}
		previousAvailable := meta.FindStatusCondition(database.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable)
		failureRecorded := previousAvailable != nil && previousAvailable.Reason == "ImportFailed" && job != nil && database.Status.JobUID == string(job.UID)
		if !failureRecorded {
			database.Status.RetryCount++
		}
		setAvailable(metav1.ConditionFalse, "ImportFailed", fmt.Sprintf("Import Job failed (attempt %d of %d)", database.Status.RetryCount, maxImportRetries))
		database.Status.ObservedGeneration = database.Generation
		if err := patchStatusIfChanged(ctx, r.Client, database, original, original.Status, database.Status); err != nil {
			return ctrl.Result{}, err
		}
		if database.Status.RetryCount < maxImportRetries && job != nil {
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
		return ctrl.Result{}, fmt.Errorf("unknown database import Job state %q", state)
	}
}

func (r *SupersetDatabaseReconciler) databaseConflict(ctx context.Context, current *supersetv1alpha1.SupersetDatabase) (bool, error) {
	list := &supersetv1alpha1.SupersetDatabaseList{}
	if err := r.List(ctx, list, client.InNamespace(current.Namespace), client.MatchingFields{databaseSupersetIndex: current.Spec.SupersetRef.Name}); err != nil {
		return false, err
	}
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == current.Name || other.DeletionTimestamp != nil {
			continue
		}
		sameDisplayName := other.Spec.Name == current.Spec.Name
		sameUUID := current.Status.UUID != nil && other.Status.UUID != nil && *other.Status.UUID == *current.Status.UUID
		if (sameDisplayName || sameUUID) && otherImportResourceWins(current, other) {
			return true, nil
		}
	}
	return false, nil
}

func (r *SupersetDatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &supersetv1alpha1.SupersetDatabase{}, databaseSupersetIndex, func(obj client.Object) []string {
		return []string{obj.(*supersetv1alpha1.SupersetDatabase).Spec.SupersetRef.Name}
	}); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&supersetv1alpha1.SupersetDatabase{}).
		Owns(&batchv1.Job{}).
		Watches(&supersetv1alpha1.Superset{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &supersetv1alpha1.SupersetDatabaseList{}
			if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace()), client.MatchingFields{databaseSupersetIndex: obj.GetName()}); err != nil {
				return nil
			}
			requests := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				requests = append(requests, reconcile.Request{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name})
			}
			return requests
		})).Complete(r)
}
