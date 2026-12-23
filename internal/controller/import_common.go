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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

const importRequeueInterval = 10 * time.Second

// parentReadyResult contains the API endpoint and image selected from the
// parent's web-server configuration.
type parentReadyResult struct {
	Parent  *supersetv1alpha1.Superset
	URL     string
	Image   string
	Version string
}

// checkParentReady verifies that the referenced Superset has completed its
// lifecycle and has a live web-server Service. A non-empty waitReason means
// the caller should publish an unavailable condition and requeue.
func checkParentReady(ctx context.Context, c client.Client, child client.Object, ref *supersetv1alpha1.SupersetRef) (*parentReadyResult, string, error) {
	if ref == nil || ref.Name == "" {
		return nil, "ParentNotFound", nil
	}
	parent := &supersetv1alpha1.Superset{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: child.GetNamespace(), Name: ref.Name}, parent); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "ParentNotFound", nil
		}
		return nil, "", fmt.Errorf("get referenced Superset: %w", err)
	}
	if parent.Spec.Suspend != nil && *parent.Spec.Suspend {
		return nil, "ParentSuspended", nil
	}
	if !conditionTrue(parent.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) || !conditionObserved(parent.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, parent.Generation) || parent.Status.ObservedGeneration != parent.Generation {
		return nil, "ParentUnavailable", nil
	}
	if !conditionTrue(parent.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete) || !conditionObserved(parent.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete, parent.Generation) {
		return nil, "ParentLifecycleIncomplete", nil
	}
	if parent.Status.Lifecycle != nil {
		switch parent.Status.Lifecycle.Phase {
		case supersetv1alpha1.LifecyclePhaseBlocked, supersetv1alpha1.LifecyclePhaseRestoring, supersetv1alpha1.LifecyclePhaseAwaitingApproval:
			return nil, "ParentLifecycleBlocked", nil
		}
	}
	jobs := &batchv1.JobList{}
	if err := c.List(ctx, jobs, client.InNamespace(parent.Namespace), client.MatchingLabels{common.LabelKeyParent: parent.Name}); err != nil {
		return nil, "", fmt.Errorf("list parent Jobs: %w", err)
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		// Import Jobs share the parent label but never gate imports.
		if j.Labels[common.LabelKeyImportJob] != "" {
			continue
		}
		task := j.Labels[common.LabelKeyInitTask]
		if task == "" {
			continue
		}
		if jobCompleteOrFailed(j) {
			continue
		}
		if j.DeletionTimestamp != nil {
			// Being replaced by the parent or retention-cleaned; no longer blocks.
			continue
		}
		// A Job belonging to an already-completed task attempt is a stale
		// leftover; the parent's status conditions remain the primary gate.
		if checksum := j.Annotations[common.AnnotationConfigChecksum]; checksum != "" && parent.Status.Lifecycle != nil {
			if completed := parent.Status.Lifecycle.LastCompletedChecksums[task]; completed != "" && checksum == completed {
				continue
			}
		}
		return nil, "ParentLifecycleRunning", nil
	}
	if parent.Spec.WebServer == nil {
		return nil, "WebServerNotConfigured", nil
	}
	serviceName, port := webServerServiceRef(parent)
	svc := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: parent.Namespace, Name: serviceName}, svc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "WebServerServiceNotFound", nil
		}
		return nil, "", fmt.Errorf("get web-server Service: %w", err)
	}
	if svc.DeletionTimestamp != nil {
		return nil, "WebServerServiceTerminating", nil
	}
	image, version := resolveWebServerImage(parent)
	return &parentReadyResult{Parent: parent, URL: "http://" + net.JoinHostPort(serviceName, strconv.Itoa(int(port))), Image: image, Version: version}, "", nil
}

func jobCompleteOrFailed(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed {
			return true
		}
	}
	return false
}

// Condition reasons for import failures the controller refuses to retry:
// rerunning the same import cannot change the outcome, so the retry counter
// is left untouched and the Job is kept for inspection.
const (
	// reasonUnableToAccess marks a client-side configuration error: the
	// Superset REST API answered 4xx (excluding 408/429), so the import
	// request itself is wrong. Updating the spec changes the checksum and
	// retries the import.
	reasonUnableToAccess = "UnableToAccess"
	// reasonIdentityCollision marks an import the runner proved would bind to
	// an existing Superset asset instead of creating one. Resolving the
	// collision in Superset and updating the spec retries the import.
	reasonIdentityCollision = "IdentityCollision"
)

// noRetryFailureRecorded reports whether the Available condition currently
// records an import failure that is not retried: a client-side configuration
// error or an identity collision. Recovery happens when the spec (or a
// dependency) changes, which changes the import checksum.
func noRetryFailureRecorded(conditions []metav1.Condition) bool {
	c := meta.FindStatusCondition(conditions, supersetv1alpha1.ConditionTypeAvailable)
	if c == nil || c.Status != metav1.ConditionFalse {
		return false
	}
	return c.Reason == reasonUnableToAccess || c.Reason == reasonIdentityCollision
}

func conditionTrue(conditions []metav1.Condition, conditionType string) bool {
	c := meta.FindStatusCondition(conditions, conditionType)
	return c != nil && c.Status == metav1.ConditionTrue
}

func conditionObserved(conditions []metav1.Condition, conditionType string, generation int64) bool {
	c := meta.FindStatusCondition(conditions, conditionType)
	return c != nil && c.ObservedGeneration == generation
}

// otherImportResourceWins determines whether other should own a duplicate
// Superset asset instead of current. A current successful import takes
// precedence so adding a duplicate cannot make the existing import
// unavailable. If neither or both have a current successful import, creation
// time and then name provide a stable tie-breaker.
func otherImportResourceWins(current, other client.Object) bool {
	currentImported := hasCurrentSuccessfulImport(current)
	otherImported := hasCurrentSuccessfulImport(other)
	if currentImported != otherImported {
		return otherImported
	}

	currentCreated := current.GetCreationTimestamp()
	otherCreated := other.GetCreationTimestamp()
	if !currentCreated.Equal(&otherCreated) {
		return otherCreated.Before(&currentCreated)
	}
	return other.GetName() > current.GetName()
}

func hasCurrentSuccessfulImport(obj client.Object) bool {
	switch resource := obj.(type) {
	case *supersetv1alpha1.SupersetDatabase:
		return resource.Status.Checksum != "" && resource.Status.ObservedGeneration == resource.Generation &&
			conditionTrue(resource.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) &&
			conditionObserved(resource.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, resource.Generation)
	case *supersetv1alpha1.SupersetDataset:
		return resource.Status.Checksum != "" && resource.Status.ObservedGeneration == resource.Generation &&
			conditionTrue(resource.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable) &&
			conditionObserved(resource.Status.Conditions, supersetv1alpha1.ConditionTypeAvailable, resource.Generation)
	default:
		return false
	}
}

// persistUUIDIfMissing persists identity before any import Job is created.
func persistUUIDIfMissing(ctx context.Context, c client.Client, child client.Object) (bool, error) {
	var current *string
	switch x := child.(type) {
	case *supersetv1alpha1.SupersetDatabase:
		current = x.Status.UUID
	case *supersetv1alpha1.SupersetDataset:
		current = x.Status.UUID
	default:
		return false, fmt.Errorf("unsupported import resource %T", child)
	}
	if current != nil && *current != "" {
		return false, nil
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return false, fmt.Errorf("generate import UUID: %w", err)
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	uuid := fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(raw[:4]), hex.EncodeToString(raw[4:6]), hex.EncodeToString(raw[6:8]), hex.EncodeToString(raw[8:10]), hex.EncodeToString(raw[10:]))
	base := child.DeepCopyObject().(client.Object)
	switch x := child.(type) {
	case *supersetv1alpha1.SupersetDatabase:
		x.Status.UUID = &uuid
	case *supersetv1alpha1.SupersetDataset:
		x.Status.UUID = &uuid
	}
	if err := c.Status().Patch(ctx, child, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("persist generated UUID: %w", err)
	}
	return true, nil
}

// secretSelectorEnv creates a SecretKeyRef-backed environment variable.
func secretSelectorEnv(name string, selector *corev1.SecretKeySelector) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: selector.DeepCopy()}}
}
