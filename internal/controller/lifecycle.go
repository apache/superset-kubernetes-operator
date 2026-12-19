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

// Package controller implements the parent Superset controller and its
// lifecycle pipeline.
//
// # Lifecycle pipeline
//
// The lifecycle pipeline is a small state machine over four sequential tasks
// (seed → migrate → rotate → init) executed as parent-owned Jobs with
// backoffLimit: 0. An optional backup task runs outside the checksum cascade,
// once per run, in front of the first pending data-mutating task (migrate or
// rotate), before drain unless it requires drain. Per-task wiring (suffix,
// phase, command builder, inputs builder, IsEnabled, BaseSpec accessor,
// status slot) lives in lifecycleTaskDescriptors (lifecycle_taskdescriptor.go);
// per-task spec construction lives in lifecycle_<task>.go; cascade math (per-task checksum
// computation, "all complete?", "what's pending?") lives in
// lifecycle_cascade.go; Job creation/state mechanics live in lifecycle_job.go.
// Adding a new task means appending a descriptor and providing a per-task
// file — no other code paths require changes.
//
// # Two phase enums
//
// Two phase enums coexist intentionally:
//
//   - lifecyclePhase* (Seeding, Draining, BackingUp, Migrating, Rotating, Initializing,
//     Restoring, Complete, Blocked, AwaitingApproval) is the lifecycle
//     sub-state, surfaced on Status.Lifecycle.Phase. It tells operators what
//     the lifecycle pipeline is currently doing.
//   - parent phase* (Upgrading, Initializing, Blocked, AwaitingApproval,
//     Running, Degraded, Suspended) is the high-level parent phase, surfaced
//     on Status.Phase. It tells users whether the Superset instance is up,
//     coming up, or upgrading.
//
// lifecycleParentPhase() bridges the two during pipeline execution.
package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	naming "github.com/apache/superset-kubernetes-operator/internal/common"
	"github.com/apache/superset-kubernetes-operator/internal/resolution"
)

const (
	taskTypeMigrate = "Migrate"
	taskTypeInit    = "Init"
	taskTypeSeed    = "Seed"
	taskTypeRotate  = "Rotate"
	taskTypeBackup  = "Backup"

	suffixMigrate = "-migrate"
	suffixInit    = "-init"
	suffixSeed    = "-seed"
	suffixRotate  = "-rotate"
	suffixBackup  = "-backup"

	annotationApproveUpgrade = "superset.apache.org/approve-upgrade"

	defaultImageTag = "latest"
)

// lifecycleResult carries the outcome of a lifecycle reconcile step.
// Complete=true means the caller may proceed past lifecycle (to components).
// TerminalFailure=true means a permanent failure was reached: the parent will
// not requeue on its own, but callers should still consider scheduled re-runs
// (cron schedules) before giving up.
// RequeueAfter>0 means wait that long before reconciling again.
// Complete/TerminalFailure/RequeueAfter are mutually exclusive outcomes
// except that RequeueAfter may coexist with !Complete.
type lifecycleResult struct {
	RequeueAfter    time.Duration
	Complete        bool
	TerminalFailure bool
}

// lifecycleComplete is the "pipeline done, move on" result.
func lifecycleComplete() lifecycleResult { return lifecycleResult{Complete: true} }

// lifecycleWait returns a "not done, requeue after taskRequeueInterval" result.
// All lifecycle steps that poll task Jobs use the same interval.
func lifecycleWait() lifecycleResult { return lifecycleResult{RequeueAfter: taskRequeueInterval} }

// lifecycleCheckpoint returns a "status changed, persist before more side
// effects" result. The next reconcile may continue from the durable state.
func lifecycleCheckpoint() lifecycleResult { return lifecycleResult{RequeueAfter: time.Second} }

// lifecycleTerminal is a "permanent failure, don't requeue on own" result.
func lifecycleTerminal() lifecycleResult { return lifecycleResult{TerminalFailure: true} }

// reconcileLifecycle orchestrates lifecycle tasks (seed + migrate + rotate + init)
// as parent-owned Jobs and gates component deployment.
func (r *SupersetReconciler) reconcileLifecycle(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	configChecksum string,
	topLevel *resolution.SharedInput,
	saName string,
) (lifecycleResult, error) {

	// If lifecycle is disabled, prune orphans and mark settled. Settling
	// (advancing LastLifecycleImage) is what stops Supervised mode from
	// re-gating image changes when no task would actually run.
	if isLifecycleDisabled(superset) {
		for _, desc := range lifecycleTaskDescriptors {
			if err := r.deleteLifecycleTaskResources(ctx, superset, desc.TaskType, desc.Suffix); err != nil {
				return lifecycleResult{}, fmt.Errorf("pruning %s task resources: %w", desc.TaskType, err)
			}
		}
		if err := r.cleanupMaintenanceResources(ctx, superset); err != nil {
			return lifecycleResult{}, fmt.Errorf("cleaning up maintenance resources: %w", err)
		}
		currentImage := resolveLifecycleImage(&superset.Spec.Image, lifecycleImageOverride(superset))
		r.settleLifecycle(superset, currentImage, "LifecycleDisabled", "Lifecycle tasks are disabled")
		superset.Status.Lifecycle = nil
		return lifecycleComplete(), nil
	}

	// Ensure lifecycle status exists.
	if superset.Status.Lifecycle == nil {
		superset.Status.Lifecycle = &supersetv1alpha1.LifecycleStatus{}
	}

	// Validate cron schedules early so invalid expressions are surfaced immediately.
	r.validateSchedules(superset)

	// Block the pipeline when the user configured seed with a malformed cron
	// schedule. Without this gate, IsEnabled would treat seed as disabled and
	// downstream tasks would silently run without the seeded database, which
	// is almost never what the user wants — typo in cron should not yield a
	// migrate/init against the wrong data set.
	if blockResult, blocked := r.gateOnInvalidSeedSchedule(superset); blocked {
		return blockResult, nil
	}

	// Block the pipeline when seed is configured outside Development/Staging.
	// CEL already forbids this, but the default seed script begins with a
	// destructive DROP DATABASE, so the controller re-checks defensively against
	// a CR that slips past admission (older CRD, direct etcd write, apiserver
	// without CEL), mirroring createDatabaseEnabled.
	if blockResult, blocked := r.gateOnSeedEnvironment(superset); blocked {
		return blockResult, nil
	}

	// Block the pipeline when backup and seed are both enabled. CEL already
	// forbids the combination; the controller re-checks defensively so a CR
	// that slips past admission does not snapshot on every seed cron tick.
	if blockResult, blocked := r.gateOnBackupWithSeed(superset); blocked {
		return blockResult, nil
	}

	// Resolve the current lifecycle image.
	var imageOverride *supersetv1alpha1.ImageOverrideSpec
	if superset.Spec.Lifecycle != nil {
		imageOverride = superset.Spec.Lifecycle.Image
	}
	currentImage := resolveLifecycleImage(&superset.Spec.Image, imageOverride)
	lastImage := superset.Status.LastLifecycleImage
	imageChanged := lastImage == "" || currentImage != lastImage
	upgradeInProgress := lastImage != "" && currentImage != lastImage
	parentLifecyclePhase := lifecycleParentPhase(upgradeInProgress)

	// Enforce supervised upgrade approval. A gated change waits for the approval
	// annotation, whose update re-triggers reconcile; the caller's periodic
	// requeue is only a fallback.
	if r.checkUpgradeGates(ctx, superset, imageChanged, lastImage, currentImage) {
		return lifecycleResult{}, nil
	}

	// Determine which tasks are enabled and prune orphans for disabled ones.
	enabledTasks := r.enabledTaskTypes(superset)

	if err := r.pruneDisabledTasks(ctx, superset, enabledTasks); err != nil {
		return lifecycleResult{}, err
	}

	// If no cascade tasks are enabled, the pipeline is already settled.
	// Advancing LastLifecycleImage here avoids re-gating Supervised image
	// changes when the user has disabled every task. Backup alone has nothing
	// to guard, so it does not count.
	if !r.anyCascadeTaskEnabled(superset) {
		superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseComplete
		r.settleLifecycle(superset, currentImage, "NoLifecycleTasks", "No lifecycle tasks configured")
		return lifecycleComplete(), nil
	}

	// Fast path: if all enabled tasks already completed with matching checksums,
	// skip drain and pipeline entirely. This prevents unnecessary component
	// disruption on steady-state reconciles.
	if r.allTasksStillComplete(superset, configChecksum) {
		if superset.Status.Lifecycle.Phase != supersetv1alpha1.LifecyclePhaseRestoring {
			superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseComplete
		}
		recordSettledChecksum(superset)
		setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
			metav1.ConditionTrue, "LifecycleComplete", "Lifecycle tasks completed successfully", superset.Generation)
		return lifecycleComplete(), nil
	}

	// With backup.requiresDrain: false, take the pre-upgrade backup before
	// drain while the current version keeps serving.
	if result, handled, err := r.backupBeforeDrain(ctx, superset, parentLifecyclePhase, configChecksum, topLevel, saName); err != nil {
		return lifecycleResult{}, err
	} else if handled {
		return result, nil
	}

	// Spin up the maintenance page before drain (if configured).
	if result, err := r.prepareMaintenancePage(ctx, superset, configChecksum, parentLifecyclePhase); err != nil {
		return lifecycleResult{}, err
	} else if !result.Complete {
		return result, nil
	}

	// Drain components if any task that will run requires it.
	drainResult, err := r.drainIfNeeded(ctx, superset, configChecksum, parentLifecyclePhase)
	if err != nil {
		return lifecycleResult{}, err
	}
	if !drainResult.Complete {
		return drainResult, nil
	}

	// Orchestrate lifecycle pipeline: seed → migrate → rotate → init.
	pipelineResult, err := r.runLifecyclePipeline(ctx, superset, upgradeInProgress, configChecksum, topLevel, saName)
	if err != nil {
		return lifecycleResult{}, err
	}
	if !pipelineResult.Complete {
		return pipelineResult, nil
	}

	// All tasks complete.
	logf.FromContext(ctx).Info("Lifecycle tasks complete, reconciling components", "image", currentImage)
	r.finalizeLifecycle(superset, currentImage)
	return lifecycleComplete(), nil
}

// enabledTaskTypes returns the set of lifecycle task types that are enabled
// for the current spec. The slice is in pipeline order.
func (r *SupersetReconciler) enabledTaskTypes(superset *supersetv1alpha1.Superset) []string {
	out := make([]string, 0, len(lifecycleTaskDescriptors))
	for _, desc := range lifecycleTaskDescriptors {
		if desc.IsEnabled(superset) {
			out = append(out, desc.TaskType)
		}
	}
	return out
}

// anyCascadeTaskEnabled reports whether at least one enabled task is part of
// the checksum cascade.
func (r *SupersetReconciler) anyCascadeTaskEnabled(superset *supersetv1alpha1.Superset) bool {
	for _, desc := range lifecycleTaskDescriptors {
		if !desc.OutOfCascade && desc.IsEnabled(superset) {
			return true
		}
	}
	return false
}

// prepareMaintenancePage brings up the maintenance Deployment and switches
// the web-server Service selector before the drain step, if configured.
// Returns Complete=true if maintenance isn't needed or the page is serving.
func (r *SupersetReconciler) prepareMaintenancePage(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	configChecksum string,
	parentPhase supersetv1alpha1.SupersetPhase,
) (lifecycleResult, error) {
	if !isMaintenancePageEnabled(superset) ||
		webServerDesiredReplicas(superset) == 0 ||
		!r.lifecycleNeedsDrain(superset, configChecksum) {
		return lifecycleComplete(), nil
	}
	hasWebWorkload, err := r.hasExistingWebServerWorkload(ctx, superset)
	if err != nil {
		return lifecycleResult{}, err
	}
	if !hasWebWorkload {
		return lifecycleComplete(), nil
	}
	ready, err := r.reconcileMaintenancePageUp(ctx, superset)
	if err != nil {
		return lifecycleResult{}, fmt.Errorf("reconciling maintenance page: %w", err)
	}
	if !ready {
		superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseDraining
		superset.Status.Phase = parentPhase
		return lifecycleWait(), nil
	}
	if err := r.reconcileWebServerService(ctx, superset); err != nil {
		return lifecycleResult{}, fmt.Errorf("switching web-server Service to maintenance: %w", err)
	}
	return lifecycleComplete(), nil
}

func lifecycleParentPhase(upgradeInProgress bool) supersetv1alpha1.SupersetPhase {
	if upgradeInProgress {
		return supersetv1alpha1.SupersetPhaseUpgrading
	}
	return supersetv1alpha1.SupersetPhaseInitializing
}

// gateOnInvalidSeedSchedule returns a terminal result when the user
// configured seed with a malformed cron schedule. CRD pattern validation only
// covers the structural shape (5-7 whitespace-separated fields of allowed
// characters); out-of-range values like "99 99 99 99 99" still pass admission
// and only fail at runtime when gronx parses them. Without this gate,
// IsEnabled would treat seed as disabled and downstream tasks would run
// against the wrong data set.
func (r *SupersetReconciler) gateOnInvalidSeedSchedule(superset *supersetv1alpha1.Superset) (lifecycleResult, bool) {
	if superset.Spec.Lifecycle == nil || superset.Spec.Lifecycle.Seed == nil {
		return lifecycleResult{}, false
	}
	seed := superset.Spec.Lifecycle.Seed
	if isDisabled(seed.Disabled) {
		return lifecycleResult{}, false
	}
	if seedScheduleIsValid(seed.CronSchedule) {
		return lifecycleResult{}, false
	}
	expr := ""
	if seed.CronSchedule != nil {
		expr = *seed.CronSchedule
	}
	message := fmt.Sprintf("seed cronSchedule %q is invalid; downstream lifecycle tasks blocked until corrected", expr)
	superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseBlocked
	superset.Status.Phase = supersetv1alpha1.SupersetPhaseBlocked
	setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
		metav1.ConditionFalse, "InvalidCronSchedule", message, superset.Generation)
	r.Recorder.Eventf(superset, nil, corev1.EventTypeWarning, "InvalidCronSchedule", "Lifecycle",
		"Lifecycle blocked: seed cronSchedule %q is invalid", expr)
	return lifecycleTerminal(), true
}

// gateOnSeedEnvironment blocks the pipeline when seed is configured but the
// environment is not Development or Staging. The CRD CEL rule already forbids
// this, but the default seed script opens with a destructive DROP DATABASE, so
// the controller re-checks defensively against a CR that slips past admission
// (older CRD version, direct etcd write, apiserver without CEL). Mirrors the
// createDatabaseEnabled precedent.
func (r *SupersetReconciler) gateOnSeedEnvironment(superset *supersetv1alpha1.Superset) (lifecycleResult, bool) {
	if superset.Spec.Lifecycle == nil || superset.Spec.Lifecycle.Seed == nil {
		return lifecycleResult{}, false
	}
	if isDisabled(superset.Spec.Lifecycle.Seed.Disabled) {
		return lifecycleResult{}, false
	}
	env := superset.Spec.Environment
	if env != nil && (*env == supersetv1alpha1.EnvironmentDevelopment || *env == supersetv1alpha1.EnvironmentStaging) {
		return lifecycleResult{}, false
	}
	message := "seed is only allowed when environment is Development or Staging; refusing to run the destructive seed"
	superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseBlocked
	superset.Status.Phase = supersetv1alpha1.SupersetPhaseBlocked
	setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
		metav1.ConditionFalse, "SeedEnvironmentNotAllowed", message, superset.Generation)
	r.Recorder.Eventf(superset, nil, corev1.EventTypeWarning, "SeedEnvironmentNotAllowed", "Lifecycle",
		"Lifecycle blocked: %s", message)
	return lifecycleTerminal(), true
}

// gateOnBackupWithSeed blocks the pipeline when backup and seed are both
// enabled. Mirrors the CEL rule; see gateOnSeedEnvironment for why the
// controller re-checks admission rules.
func (r *SupersetReconciler) gateOnBackupWithSeed(superset *supersetv1alpha1.Superset) (lifecycleResult, bool) {
	if !r.isTaskEnabled(superset, taskTypeBackup) || superset.Spec.Lifecycle.Seed == nil || isDisabled(superset.Spec.Lifecycle.Seed.Disabled) {
		return lifecycleResult{}, false
	}
	message := "lifecycle.backup and lifecycle.seed are mutually exclusive; disable one of them"
	superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseBlocked
	superset.Status.Phase = supersetv1alpha1.SupersetPhaseBlocked
	setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
		metav1.ConditionFalse, "BackupWithSeedNotAllowed", message, superset.Generation)
	r.Recorder.Eventf(superset, nil, corev1.EventTypeWarning, "BackupWithSeedNotAllowed", "Lifecycle",
		"Lifecycle blocked: %s", message)
	return lifecycleTerminal(), true
}

// finalizeLifecycle updates status after all lifecycle tasks complete.
// Maintenance teardown is handled separately in reconcileMaintenanceReturn(),
// gated on web-server readiness. The upgrade approval annotation is cleared by
// the parent reconciler after status is persisted, so a status patch failure
// does not leave the annotation cleared (which would re-gate Supervised
// upgrades on the next reconcile while LastLifecycleImage was stale).
func (r *SupersetReconciler) finalizeLifecycle(superset *supersetv1alpha1.Superset, currentImage string) {
	if anyComponentEnabled(superset) {
		superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseRestoring
	} else {
		superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseComplete
	}
	r.settleLifecycle(superset, currentImage, "LifecycleComplete", "Lifecycle tasks completed successfully")
}

// settleLifecycle records that the lifecycle pipeline has nothing more to do
// for the current image. Used by all completion paths (lifecycle disabled, no
// enabled tasks, finalize after a successful run). Advancing
// LastLifecycleImage is what prevents the upgrade gate from re-triggering on
// the next reconcile when no task would actually run.
func (r *SupersetReconciler) settleLifecycle(superset *supersetv1alpha1.Superset, currentImage, reason, message string) {
	superset.Status.LastLifecycleImage = currentImage
	if superset.Status.Lifecycle != nil {
		superset.Status.Lifecycle.Upgrade = nil
	}
	recordSettledChecksum(superset)
	setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
		metav1.ConditionTrue, reason, message, superset.Generation)
}

// clearUpgradeApprovalAnnotation removes the supervised upgrade approval
// annotation. Called by the parent reconciler after the post-lifecycle status
// patch succeeds, so a failed status patch never leaves the annotation
// cleared while LastLifecycleImage is still stale.
func (r *SupersetReconciler) clearUpgradeApprovalAnnotation(ctx context.Context, superset *supersetv1alpha1.Superset) error {
	annotations := superset.GetAnnotations()
	if annotations == nil {
		return nil
	}
	if _, ok := annotations[annotationApproveUpgrade]; !ok {
		return nil
	}
	patch := client.MergeFrom(superset.DeepCopy())
	delete(annotations, annotationApproveUpgrade)
	superset.SetAnnotations(annotations)
	if err := r.Patch(ctx, superset, patch); err != nil {
		return fmt.Errorf("clearing upgrade approval annotation: %w", err)
	}
	return nil
}

// runLifecyclePipeline executes the sequential task pipeline (seed → migrate → rotate → init).
// Each task receives an incoming checksum from the previous task, creating a chain
// that automatically invalidates downstream tasks when upstream re-executes.
func (r *SupersetReconciler) runLifecyclePipeline(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	upgradeInProgress bool,
	configChecksum string,
	topLevel *resolution.SharedInput,
	saName string,
) (lifecycleResult, error) {
	parentPhase := lifecycleParentPhase(upgradeInProgress)
	backupConsidered := false
	for _, step := range r.walkLifecycleCascade(superset, configChecksum) {
		// Snapshot the metastore once per run, in front of the first guarded
		// (data-mutating) task that has not started yet.
		if !backupConsidered && r.backupGatesStep(superset, step) {
			backupConsidered = true
			result, err := r.runBackupTask(ctx, superset, parentPhase, configChecksum, topLevel, saName)
			if err != nil {
				return lifecycleResult{}, err
			}
			if !result.Complete {
				return result, nil
			}
		}

		superset.Status.Lifecycle.Phase = step.Desc.Phase
		superset.Status.Phase = parentPhase

		result, err := r.reconcileLifecycleTask(ctx, superset, step.Desc.TaskType, step.Desc.Suffix, step.Command, step.TaskChecksum, configChecksum, topLevel, saName)
		if err != nil {
			return lifecycleResult{}, fmt.Errorf("reconciling %s task: %w", step.Desc.TaskType, err)
		}
		if !result.Complete {
			return result, nil
		}
	}
	return lifecycleComplete(), nil
}

// backupBeforeDrain runs the backup task ahead of maintenance and drain when
// it is configured with requiresDrain: false and a pending migrate or rotate
// task needs a snapshot. It returns handled=true while the backup is still
// running or has failed, so the caller stops before touching any workload.
// Once it completes, the pipeline finds the backup already done for this run
// and proceeds straight to the guarded task. By default the backup instead
// runs inside the pipeline, after drain, so the snapshot matches the database
// that migrate sees; a failed backup leaves components drained.
func (r *SupersetReconciler) backupBeforeDrain(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	parentPhase supersetv1alpha1.SupersetPhase,
	configChecksum string,
	topLevel *resolution.SharedInput,
	saName string,
) (lifecycleResult, bool, error) {
	if !r.isTaskEnabled(superset, taskTypeBackup) || r.taskRequiresDrain(superset, taskTypeBackup) {
		return lifecycleResult{}, false, nil
	}
	gated := false
	for _, step := range r.walkLifecycleCascade(superset, configChecksum) {
		if r.backupGatesStep(superset, step) {
			gated = true
			break
		}
	}
	if !gated {
		return lifecycleResult{}, false, nil
	}
	result, err := r.runBackupTask(ctx, superset, parentPhase, configChecksum, topLevel, saName)
	if err != nil {
		return lifecycleResult{}, false, err
	}
	return result, !result.Complete, nil
}

// runBackupTask reconciles the backup task Job for the current settled
// baseline.
func (r *SupersetReconciler) runBackupTask(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	parentPhase supersetv1alpha1.SupersetPhase,
	configChecksum string,
	topLevel *resolution.SharedInput,
	saName string,
) (lifecycleResult, error) {
	desc := lifecycleTaskDescriptorByType(taskTypeBackup)
	superset.Status.Lifecycle.Phase = desc.Phase
	superset.Status.Phase = parentPhase
	result, err := r.reconcileLifecycleTask(ctx, superset, desc.TaskType, desc.Suffix, desc.BuildCommand(r, superset), backupTaskChecksum(superset), configChecksum, topLevel, saName)
	if err != nil {
		return lifecycleResult{}, fmt.Errorf("reconciling %s task: %w", desc.TaskType, err)
	}
	return result, nil
}

// checkUpgradeGates records the in-flight image change and enforces supervised
// approval. Version direction is not inspected — any image change proceeds and
// re-runs migrate. Returns true if the change is gated (awaiting approval) and
// the caller should stop reconciling until the approval annotation is set.
func (r *SupersetReconciler) checkUpgradeGates(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	imageChanged bool,
	lastImage, currentImage string,
) bool {
	log := logf.FromContext(ctx)

	if !imageChanged || lastImage == "" {
		return false
	}

	oldTag := tagFromImageRef(lastImage)
	newTag := tagFromImageRef(currentImage)
	approvalToken := upgradeApprovalToken(lastImage, currentImage)
	log.V(2).Info("Detected lifecycle image change", "from", oldTag, "to", newTag)

	// Any version change re-runs migrate (superset db upgrade); direction is
	// not inspected. Superset supports `superset db downgrade`, but down
	// migrations are poorly tested and frequently break, so the operator does
	// not attempt to run them — pinning back to an older image just re-runs the
	// forward migration. Blocking the change instead strands deployments that
	// need to pin back after a failed upgrade. The operator runs the migration
	// on every change and relies on the optional pre-upgrade backup task
	// (spec.lifecycle.backup) as the safety net.
	contextMatches := upgradeContextMatches(superset.Status.Lifecycle.Upgrade, oldTag, newTag, approvalToken)

	if !contextMatches {
		superset.Status.Lifecycle.Upgrade = &supersetv1alpha1.UpgradeContext{
			FromTag:       oldTag,
			ToTag:         newTag,
			ApprovalToken: approvalToken,
			StartedAt:     nowPtr(),
		}
	}

	// Supervised mode: check for approval annotation.
	if getUpgradeMode(superset) == supersetv1alpha1.UpgradeModeSupervised {
		annotations := superset.GetAnnotations()
		if !contextMatches || annotations == nil || annotations[annotationApproveUpgrade] != approvalToken {
			message := fmt.Sprintf("Upgrade from %s to %s detected. Approve with: kubectl annotate superset %s %s=%s",
				superset.Status.Lifecycle.Upgrade.FromTag,
				superset.Status.Lifecycle.Upgrade.ToTag,
				superset.Name, annotationApproveUpgrade, approvalToken)
			if !contextMatches || !hasLifecycleConditionReason(superset, "AwaitingApproval") {
				log.Info("Upgrade awaiting approval", "name", superset.Name, "from", oldTag, "to", newTag)
				r.Recorder.Eventf(superset, nil, corev1.EventTypeNormal, "AwaitingApproval", "Lifecycle", "%s", message)
			} else {
				log.V(1).Info("Upgrade still awaiting approval", "name", superset.Name, "from", oldTag, "to", newTag)
			}
			setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
				metav1.ConditionFalse, "AwaitingApproval", message, superset.Generation)
			superset.Status.Phase = supersetv1alpha1.SupersetPhaseAwaitingApproval
			superset.Status.Lifecycle.Phase = supersetv1alpha1.LifecyclePhaseAwaitingApproval
			return true
		}
	}

	return false
}

func upgradeContextMatches(
	upgrade *supersetv1alpha1.UpgradeContext,
	fromTag string,
	toTag string,
	approvalToken string,
) bool {
	return upgrade != nil &&
		upgrade.FromTag == fromTag &&
		upgrade.ToTag == toTag &&
		upgrade.ApprovalToken == approvalToken
}

func upgradeApprovalToken(fromImage, toImage string) string {
	return computeChecksum(struct {
		FromImage string `json:"fromImage"`
		ToImage   string `json:"toImage"`
	}{
		FromImage: fromImage,
		ToImage:   toImage,
	})
}

// reconcileLifecycleTask creates or manages a single parent-owned lifecycle task
// Job and stores durable execution state on the parent Superset status.
// The checksum is pre-computed by the caller (strategy-aware + upstream propagation).
func (r *SupersetReconciler) reconcileLifecycleTask(
	ctx context.Context,
	superset *supersetv1alpha1.Superset,
	taskType string,
	suffix string,
	command []string,
	taskChecksum string,
	configChecksum string,
	topLevel *resolution.SharedInput,
	saName string,
) (lifecycleResult, error) {
	log := logf.FromContext(ctx)
	taskName := superset.Name + suffix

	// Build the task's flat spec and pod configuration.
	flatSpec, renderedConfig := r.buildTaskFlatSpec(superset, taskType, command, configChecksum, topLevel, saName)
	bootstrapScript := ""
	if taskUsesSupersetConfig(taskType) {
		bootstrapScript = effectiveLifecycleBootstrapScript(&superset.Spec)
	}

	// Create the ConfigMap before the task Pod (only for tasks that need Python config).
	if renderedConfig != "" || bootstrapScript != "" {
		if err := reconcileParentOwnedConfigMap(ctx, r.Client, r.Scheme, superset, renderedConfig, bootstrapScript, taskName, componentLabels(string(naming.ComponentInit), taskName)); err != nil {
			return lifecycleResult{}, fmt.Errorf("reconciling ConfigMap for lifecycle task %s: %w", taskName, err)
		}
	}

	taskRef := ensureTaskStatus(superset, taskType)
	taskRef.DesiredChecksum = taskChecksum
	taskRef.MaxRetries = r.taskMaxRetriesValue(superset, taskType)
	r.projectScheduleStatus(superset, taskType, taskRef)

	if taskRef.State == supersetv1alpha1.TaskStateComplete && taskRef.CompletedChecksum == taskChecksum {
		rememberCompletedTaskChecksum(superset, taskType, taskChecksum)
		log.V(1).Info("Task complete (checksum match, skipping)", "task", taskType)
		return lifecycleComplete(), nil
	}

	if taskRef.State == supersetv1alpha1.TaskStateFailed && taskRef.CompletedChecksum == taskChecksum && taskRef.Attempts >= taskRef.MaxRetries {
		// A terminally failed task is normally not retried. But if the user has
		// since changed the task's pod spec (e.g. fixed a securityContext or
		// bumped resources), that change may be exactly what fixes the failure —
		// so fall through to the stale-reset path below to give it another run.
		// Absent a pod-spec change we stay terminal, so genuine failures (bad
		// migration SQL, etc.) don't loop.
		podSpecChanged, err := r.taskPodSpecChanged(ctx, superset, taskName, &flatSpec)
		if err != nil {
			return lifecycleResult{}, fmt.Errorf("checking pod spec for failed task %s: %w", taskName, err)
		}
		if !podSpecChanged {
			log.V(1).Info("Task permanently failed", "task", taskType)
			setCondition(&superset.Status.Conditions, supersetv1alpha1.ConditionTypeLifecycleComplete,
				metav1.ConditionFalse, "TaskFailed", fmt.Sprintf("%s: %s", taskType, taskRef.Message), superset.Generation)
			return lifecycleTerminal(), nil
		}
		log.Info("Task previously failed but pod spec changed; retrying", "task", taskType)
	}

	if taskRef.State == supersetv1alpha1.TaskStateComplete || taskRef.State == supersetv1alpha1.TaskStateFailed || (taskRef.CompletedChecksum != "" && taskRef.CompletedChecksum != taskChecksum) {
		log.Info("Task status is stale, resetting to re-run", "task", taskType,
			"completedChecksum", taskRef.CompletedChecksum, "expectedChecksum", taskChecksum)
		if err := r.deleteTaskJobs(ctx, superset, taskName); err != nil {
			return lifecycleResult{}, fmt.Errorf("deleting stale task jobs for %s: %w", taskName, err)
		}
		resetTaskStatusForRun(taskRef, taskChecksum, taskRef.MaxRetries)
		return lifecycleWait(), nil
	}

	result, err := r.reconcileLifecycleTaskJob(ctx, superset, taskName, taskType, &flatSpec, taskChecksum, taskRef)
	if err != nil {
		return lifecycleResult{}, err
	}
	if result.Complete {
		rememberCompletedTaskChecksum(superset, taskType, taskChecksum)
		return lifecycleComplete(), nil
	}
	return result, nil
}

// buildTaskFlatSpec constructs the fully-resolved FlatComponentSpec for a task Job.
// Seed tasks use a database-tool image; migrate/init use the Superset image.
// Returns (flatSpec, renderedConfig) — renderedConfig is empty for seed.
// taskPodRetention returns the retention spec for a task type.
func (r *SupersetReconciler) taskPodRetention(superset *supersetv1alpha1.Superset, taskType string) *supersetv1alpha1.PodRetentionSpec {
	if superset.Spec.Lifecycle == nil {
		return nil
	}
	if desc := lifecycleTaskDescriptorByType(taskType); desc != nil && desc.PodRetention != nil {
		if retention := desc.PodRetention(superset); retention != nil {
			return retention
		}
	}
	return superset.Spec.Lifecycle.PodRetention
}

// pruneDisabledTasks deletes task Jobs/config for disabled tasks and clears
// their projected status. enabledTaskTypes is the result of enabledTaskTypes()
// — descriptors not represented in the slice are pruned.
func (r *SupersetReconciler) pruneDisabledTasks(ctx context.Context, superset *supersetv1alpha1.Superset, enabledTaskTypes []string) error {
	enabled := make(map[string]struct{}, len(enabledTaskTypes))
	for _, t := range enabledTaskTypes {
		enabled[t] = struct{}{}
	}
	for _, desc := range lifecycleTaskDescriptors {
		if _, ok := enabled[desc.TaskType]; ok {
			continue
		}
		if err := r.deleteLifecycleTaskResources(ctx, superset, desc.TaskType, desc.Suffix); err != nil {
			return fmt.Errorf("deleting %s task resources: %w", desc.TaskType, err)
		}
	}
	return nil
}

func (r *SupersetReconciler) deleteLifecycleTaskResources(ctx context.Context, superset *supersetv1alpha1.Superset, taskType, suffix string) error {
	taskName := superset.Name + suffix
	if err := r.deleteTaskJobs(ctx, superset, taskName); err != nil {
		return err
	}
	if taskUsesSupersetConfig(taskType) {
		if err := reconcileParentOwnedConfigMap(ctx, r.Client, r.Scheme, superset, "", "", taskName, nil); err != nil {
			return err
		}
	}
	if superset.Status.Lifecycle != nil {
		if desc := lifecycleTaskDescriptorByType(taskType); desc != nil {
			*desc.TaskRef(superset.Status.Lifecycle) = nil
		}
		if superset.Status.Lifecycle.LastCompletedChecksums != nil {
			delete(superset.Status.Lifecycle.LastCompletedChecksums, taskType)
		}
	}
	return nil
}

func (r *SupersetReconciler) taskMaxRetries(superset *supersetv1alpha1.Superset, taskType string) *int32 {
	desc := lifecycleTaskDescriptorByType(taskType)
	if desc == nil {
		return nil
	}
	if base := desc.BaseSpec(superset); base != nil {
		return base.MaxRetries
	}
	return nil
}

func (r *SupersetReconciler) taskMaxRetriesValue(superset *supersetv1alpha1.Superset, taskType string) int32 {
	if ptr := r.taskMaxRetries(superset, taskType); ptr != nil {
		return *ptr
	}
	return defaultMaxRetries
}

func (r *SupersetReconciler) taskTimeout(superset *supersetv1alpha1.Superset, taskType string) *metav1.Duration {
	desc := lifecycleTaskDescriptorByType(taskType)
	if desc == nil {
		return nil
	}
	if base := desc.BaseSpec(superset); base != nil {
		return base.Timeout
	}
	return nil
}

func (r *SupersetReconciler) taskTimeoutValue(superset *supersetv1alpha1.Superset, taskType string) time.Duration {
	if timeout := r.taskTimeout(superset, taskType); timeout != nil {
		return timeout.Duration
	}
	if desc := lifecycleTaskDescriptorByType(taskType); desc != nil && desc.DefaultTimeout > 0 {
		return desc.DefaultTimeout
	}
	return defaultInitTimeout
}

func (r *SupersetReconciler) taskRetentionPolicyValue(superset *supersetv1alpha1.Superset, taskType string) supersetv1alpha1.PodRetentionPolicy {
	if retention := r.taskPodRetention(superset, taskType); retention != nil && retention.Policy != nil {
		return *retention.Policy
	}
	return defaultRetentionPolicy
}

func getUpgradeMode(superset *supersetv1alpha1.Superset) supersetv1alpha1.UpgradeMode {
	if superset.Spec.Lifecycle != nil && superset.Spec.Lifecycle.UpgradeMode != nil {
		return *superset.Spec.Lifecycle.UpgradeMode
	}
	return supersetv1alpha1.UpgradeModeAutomatic
}

// taskRequiresDrain returns whether a task requires components to be drained.
// Defaults: seed=true (DROP DATABASE needs no connections), backup=true (no
// writes land between the dump and migrate; see backupBeforeDrain),
// migrate=true (schema changes risk deadlocks), init=false (roles/permissions
// are safe).
func (r *SupersetReconciler) taskRequiresDrain(superset *supersetv1alpha1.Superset, taskType string) bool {
	desc := lifecycleTaskDescriptorByType(taskType)
	if desc == nil {
		return false
	}
	if base := desc.BaseSpec(superset); base != nil && base.RequiresDrain != nil {
		return *base.RequiresDrain
	}
	return desc.DrainsByDefault
}
