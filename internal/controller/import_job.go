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
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
	"github.com/apache/superset-kubernetes-operator/internal/common"
)

const (
	importScriptVersion = "v1"
	importJobTimeout    = 10 * time.Minute
	importScriptPath    = "/app/pythonpath/superset_import_runner.py"
)

//go:embed superset_import_runner.py
var ImportRunnerScript string

type importJobConfig struct {
	Image      string
	Child      client.Object
	ParentName string
	Kind       string
	Checksum   string
	Settings   map[string]string
	Secrets    map[string]*corev1.SecretKeySelector
}

type importJobState string

const (
	importJobCreated   importJobState = "Created"
	importJobPending   importJobState = "Pending"
	importJobRunning   importJobState = "Running"
	importJobSucceeded importJobState = "Succeeded"
	importJobFailed    importJobState = "Failed"
	importJobStale     importJobState = "Stale"
)

// ensureImportJob creates or observes the one stable Job for this child.
// It deletes stale Jobs and waits for Kubernetes to finish their foreground
// deletion before allowing a replacement to be created.
func ensureImportJob(ctx context.Context, c client.Client, scheme *runtime.Scheme, cfg importJobConfig) (*batchv1.Job, importJobState, error) {
	if cfg.Child == nil || cfg.Image == "" || cfg.Checksum == "" {
		return nil, "", fmt.Errorf("incomplete import Job configuration")
	}
	if cfg.ParentName == "" {
		cfg.ParentName = importParentName(cfg.Child)
	}
	if cfg.ParentName == "" {
		return nil, "", fmt.Errorf("import resource has no Superset reference")
	}
	short := strings.TrimPrefix(cfg.Checksum, "sha256:")
	if len(short) > 10 {
		short = short[:10]
	}
	name := stableImportJobName(cfg.Child, cfg.Kind)
	cmName := stableImportConfigMapName(cfg.Child, cfg.Kind, cfg.Checksum)
	labels := map[string]string{
		"superset.apache.org/import-child":    cfg.Child.GetName(),
		"superset.apache.org/import-kind":     strings.ToLower(cfg.Kind),
		"superset.apache.org/import-version":  importScriptVersion,
		common.LabelKeyParent:                 cfg.ParentName,
		"superset.apache.org/import-checksum": short,
		common.LabelKeyImportJob:              "true",
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: cfg.Child.GetNamespace(), Labels: labels}, Data: map[string]string{"superset_import_runner.py": ImportRunnerScript}}
	if err := controllerutil.SetControllerReference(cfg.Child, cm, scheme); err != nil {
		return nil, "", err
	}
	if err := c.Create(ctx, cm); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, "", fmt.Errorf("create import runner ConfigMap: %w", err)
		}
		current := &corev1.ConfigMap{}
		if getErr := c.Get(ctx, types.NamespacedName{Namespace: cm.Namespace, Name: cm.Name}, current); getErr != nil {
			return nil, "", fmt.Errorf("get import runner ConfigMap: %w", getErr)
		}
		if current.Data["superset_import_runner.py"] != ImportRunnerScript {
			current.Data = cm.Data
			current.Labels = cm.Labels
			if updateErr := c.Update(ctx, current); updateErr != nil {
				return nil, "", fmt.Errorf("update import runner ConfigMap: %w", updateErr)
			}
		}
	}
	job := &batchv1.Job{}
	err := c.Get(ctx, types.NamespacedName{Namespace: cfg.Child.GetNamespace(), Name: name}, job)
	if apierrors.IsNotFound(err) {
		if err := removeObsoleteImportConfigMaps(ctx, c, cfg.Child, cmName); err != nil {
			return nil, "", err
		}
		job = buildImportJob(cfg, name, cmName, labels, short)
		if err := controllerutil.SetControllerReference(cfg.Child, job, scheme); err != nil {
			return nil, "", err
		}
		if err := c.Create(ctx, job); err != nil {
			return nil, "", fmt.Errorf("create import Job: %w", err)
		}
		return job, importJobCreated, nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("get import Job: %w", err)
	}
	if job.DeletionTimestamp != nil {
		return job, importJobStale, nil
	}
	if job.Annotations["superset.apache.org/import-checksum"] != cfg.Checksum {
		if job.DeletionTimestamp == nil {
			policy := metav1.DeletePropagationForeground
			if err := c.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
				return nil, "", fmt.Errorf("delete stale import Job: %w", err)
			}
		}
		return job, importJobStale, nil
	}
	for _, condition := range job.Status.Conditions {
		switch condition.Type {
		case batchv1.JobComplete:
			return job, importJobSucceeded, nil
		case batchv1.JobFailed:
			return job, importJobFailed, nil
		}
	}
	if job.Status.Active > 0 {
		return job, importJobRunning, nil
	}
	return job, importJobPending, nil
}

func removeObsoleteImportConfigMaps(ctx context.Context, c client.Client, child client.Object, keep string) error {
	list := &corev1.ConfigMapList{}
	if err := c.List(ctx, list, client.InNamespace(child.GetNamespace()), client.MatchingLabels{"superset.apache.org/import-child": child.GetName()}); err != nil {
		return fmt.Errorf("list import runner ConfigMaps: %w", err)
	}
	for i := range list.Items {
		cm := &list.Items[i]
		if cm.Name == keep {
			continue
		}
		if err := c.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete obsolete import runner ConfigMap: %w", err)
		}
	}
	return nil
}

func importParentName(child client.Object) string {
	switch value := child.(type) {
	case *supersetv1alpha1.SupersetDatabase:
		return value.Spec.SupersetRef.Name
	case *supersetv1alpha1.SupersetDataset:
		return value.Spec.SupersetRef.Name
	default:
		return ""
	}
}

func stableImportJobName(child client.Object, kind string) string {
	h := sha256.Sum256([]byte(child.GetNamespace() + "/" + child.GetName() + "/" + kind))
	base := strings.ToLower(child.GetName())
	if len(base) > 38 {
		base = base[:38]
	}
	return strings.Trim(base, "-") + "-" + strings.ToLower(kind) + "-" + hex.EncodeToString(h[:4])
}

func stableImportConfigMapName(child client.Object, kind, checksum string) string {
	h := sha256.Sum256([]byte(child.GetNamespace() + "/" + child.GetName() + "/" + kind + "/" + checksum))
	base := strings.ToLower(child.GetName())
	if len(base) > 40 {
		base = base[:40]
	}
	return strings.Trim(base, "-") + "-script-" + hex.EncodeToString(h[:4])
}

func buildImportJob(cfg importJobConfig, name, cmName string, labels map[string]string, checksumShort string) *batchv1.Job {
	data, _ := json.Marshal(cfg.Settings)
	envs := make([]corev1.EnvVar, 0, 1+len(cfg.Secrets))
	envs = append(envs, corev1.EnvVar{Name: "SUPERSET_IMPORT_SETTINGS", Value: string(data)})
	for name, selector := range cfg.Secrets {
		envs = append(envs, secretSelectorEnv(name, selector))
	}
	backoff := int32(0)
	ttl := int32(3600)
	activeDeadline := int64(importJobTimeout.Seconds())
	checksum := cfg.Checksum
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cfg.Child.GetNamespace(), Labels: labels, Annotations: map[string]string{"superset.apache.org/import-checksum": checksum, "superset.apache.org/checksum-short": checksumShort}}, Spec: batchv1.JobSpec{
		BackoffLimit: &backoff, TTLSecondsAfterFinished: &ttl, ActiveDeadlineSeconds: &activeDeadline,
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{Name: common.Container, Image: cfg.Image, Command: []string{"python", importScriptPath}, Env: envs, VolumeMounts: []corev1.VolumeMount{{Name: "runner", MountPath: "/app/pythonpath", ReadOnly: true}}}},
			Volumes:    []corev1.Volume{{Name: "runner", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: cmName}}}}},
		}}}}
}

// importChecksum hashes configuration references and values except for actual Secret contents.
func importChecksum(value any) string { return computeChecksum(value) }
