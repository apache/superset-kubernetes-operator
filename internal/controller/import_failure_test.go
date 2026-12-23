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
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/apache/superset-kubernetes-operator/internal/common"
)

// failedImportPod builds a pod the Kubernetes Job controller would produce for
// a failed one-shot import Job: job-name labeled, with a terminated `superset`
// container whose termination log carries the runner's classification message.
func failedImportPod(name, jobName, labelKey, message string) *corev1.Pod {
	pod := &corev1.Pod{
		Name:      name,
		Namespace: "default",
		Labels:    map[string]string{labelKey: jobName},
	}
	if message != "" {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: common.Container,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Message: message,
			}},
		}}
	}
	return pod
}

func TestImportJobFailureDetail(t *testing.T) {
	ctx := context.Background()
	job := func(name string) *batchv1.Job {
		return &batchv1.Job{Name: name, Namespace: "default"}
	}

	t.Run("parses a terminated container message", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", `{"category":"config_error","status":404}`)
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		category, status := importJobFailureDetail(ctx, c, job("import-job"))
		if category != "config_error" || status != "404" {
			t.Errorf("got (%q, %q), want (config_error, 404)", category, status)
		}
	})

	t.Run("formats a string status verbatim", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", `{"category":"identity_collision","status":"unknown"}`)
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		category, status := importJobFailureDetail(ctx, c, job("import-job"))
		if category != "identity_collision" || status != "unknown" {
			t.Errorf("got (%q, %q), want (identity_collision, unknown)", category, status)
		}
	})

	t.Run("malformed JSON degrades to no detail", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", "Traceback (most recent call last):")
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		if category, status := importJobFailureDetail(ctx, c, job("import-job")); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})

	t.Run("valid JSON without a category degrades to no detail", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", `{"status":500}`)
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		if category, status := importJobFailureDetail(ctx, c, job("import-job")); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})

	t.Run("no pods degrades to no detail", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
		if category, status := importJobFailureDetail(ctx, c, job("import-job")); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})

	t.Run("falls back to the legacy job-name label", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "job-name", `{"category":"http_error","status":502}`)
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		category, status := importJobFailureDetail(ctx, c, job("import-job"))
		if category != "http_error" || status != "502" {
			t.Errorf("got (%q, %q), want (http_error, 502)", category, status)
		}
	})

	t.Run("non-terminated container degrades to no detail", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", "")
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: common.Container, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		if category, status := importJobFailureDetail(ctx, c, job("import-job")); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})

	t.Run("terminated other container is ignored", func(t *testing.T) {
		pod := failedImportPod("pod", "import-job", "batch.kubernetes.io/job-name", `{"category":"config_error","status":400}`)
		pod.Status.ContainerStatuses[0].Name = "sidecar"
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
		if category, status := importJobFailureDetail(ctx, c, job("import-job")); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})

	t.Run("nil job degrades to no detail", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
		if category, status := importJobFailureDetail(ctx, c, nil); category != "" || status != "" {
			t.Errorf("got (%q, %q), want empty", category, status)
		}
	})
}

func TestNoRetryFailureRecorded(t *testing.T) {
	available := func(status metav1.ConditionStatus, reason string) []metav1.Condition {
		return []metav1.Condition{{Type: "Available", Status: status, Reason: reason, ObservedGeneration: 1}}
	}
	cases := map[string]struct {
		conditions []metav1.Condition
		want       bool
	}{
		"Available False with UnableToAccess":    {available(metav1.ConditionFalse, "UnableToAccess"), true},
		"Available False with IdentityCollision": {available(metav1.ConditionFalse, "IdentityCollision"), true},
		"Available False with ImportFailed":      {available(metav1.ConditionFalse, "ImportFailed"), false},
		"no conditions":                          {nil, false},
		"Available True with UnableToAccess":     {available(metav1.ConditionTrue, "UnableToAccess"), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := noRetryFailureRecorded(tc.conditions); got != tc.want {
				t.Errorf("noRetryFailureRecorded = %v, want %v", got, tc.want)
			}
		})
	}
}
