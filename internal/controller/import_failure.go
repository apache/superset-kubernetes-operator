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
	"encoding/json"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/apache/superset-kubernetes-operator/internal/common"
)

// Failure classes the import runner writes to its termination message on
// failure. The controller classifies only by category; the status value is
// informational and surfaced in condition messages.
const (
	// importFailureConfigError marks a Superset REST API 4xx response
	// (excluding 408/429): a user-side configuration error that rerunning the
	// same import cannot fix.
	importFailureConfigError = "config_error"
	// importFailureIdentityCollision marks a post-import re-probe that proved
	// a foreign Superset asset claimed the import identity, so no asset was
	// created for this import.
	importFailureIdentityCollision = "identity_collision"
)

// Job-name labels the Job controller stamps on pods. Modern clusters use the
// batch.kubernetes.io prefix; the short form is the legacy spelling kept for
// compatibility and older test environments.
const (
	importPodLabelJobName       = "batch.kubernetes.io/job-name"
	importPodLabelJobNameLegacy = "job-name"
)

// importFailureDetail mirrors the JSON termination message the import runner
// writes on failure: {"category": "<category>", "status": <int-or-string>}.
// Status is deliberately any: the runner formats it from either an HTTP code
// or a string, and the controller only classifies by category.
type importFailureDetail struct {
	Category string `json:"category"`
	Status   any    `json:"status"`
}

// importJobFailureDetail reads the failure classification the import runner
// recorded on the failed Job's pod. It lists the Job's pods by job-name label
// (modern first, then legacy) and parses the terminated `superset`
// container's termination message. The first successfully parsed detail wins;
// lookup problems, missing pods (for example after the finished-Job TTL
// garbage-collected them), and unparseable messages all degrade to ("", "")
// so callers fall back to the generic retry path instead of erroring.
func importJobFailureDetail(ctx context.Context, c client.Client, job *batchv1.Job) (string, string) {
	if job == nil {
		return "", ""
	}
	for _, label := range []string{importPodLabelJobName, importPodLabelJobNameLegacy} {
		pods := &corev1.PodList{}
		if err := c.List(ctx, pods, client.InNamespace(job.Namespace), client.MatchingLabels{label: job.Name}); err != nil {
			continue
		}
		for i := range pods.Items {
			for _, cs := range pods.Items[i].Status.ContainerStatuses {
				if cs.Name != common.Container || cs.State.Terminated == nil {
					continue
				}
				var detail importFailureDetail
				if err := json.Unmarshal([]byte(cs.State.Terminated.Message), &detail); err != nil || detail.Category == "" {
					continue
				}
				if detail.Status == nil {
					return detail.Category, "unknown"
				}
				return detail.Category, fmt.Sprintf("%v", detail.Status)
			}
		}
	}
	return "", ""
}
