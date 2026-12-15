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
	"testing"

	supersetv1alpha1 "github.com/apache/superset-kubernetes-operator/api/v1alpha1"
)

// FuzzCompareImages exercises compareImages with arbitrary image tags. The
// tags come from the (trusted) Superset CR spec, so this is a robustness check:
// tag parsing must never panic and the result must obey the ordering
// contract. See docs/contributing/development-guidelines.md (Fuzzing).
func FuzzCompareImages(f *testing.F) {
	seeds := [][2]string{
		{"6.0.0", "6.0.1"},
		{"6.1.0", "6.0.0"},
		{"6.0.0", "6.0.0-py312"},
		{"v6.0.0", "6.0.0-dev-arm"},
		{"6.0.0rc4", "6.0.0"},
		{"6.0.0rc9", "6.0.0rc10"},
		{"6.0.0-websocket", "6.0.0"},
		{"latest", "6.0.0"},
		{"7a46732", "1234567"},
		{"6.0.0+build.1", "6.0.0"},
		{"", "x"},
	}
	for _, s := range seeds {
		f.Add(s[0], s[1])
	}

	inverse := map[supersetv1alpha1.UpgradeDirection]supersetv1alpha1.UpgradeDirection{
		supersetv1alpha1.UpgradeDirectionUpgrade:   supersetv1alpha1.UpgradeDirectionDowngrade,
		supersetv1alpha1.UpgradeDirectionDowngrade: supersetv1alpha1.UpgradeDirectionUpgrade,
		supersetv1alpha1.UpgradeDirectionSame:      supersetv1alpha1.UpgradeDirectionSame,
		supersetv1alpha1.UpgradeDirectionUnknown:   supersetv1alpha1.UpgradeDirectionUnknown,
	}

	f.Fuzz(func(t *testing.T, oldTag, newTag string) {
		oldImage := "apache/superset:" + oldTag
		newImage := "apache/superset:" + newTag

		got := compareImages(oldImage, newImage)
		want, ok := inverse[got]
		if !ok {
			t.Fatalf("compareImages(%q, %q) = %q, not a defined UpgradeDirection", oldImage, newImage, got)
		}

		// Swapping the arguments inverts the direction: an upgrade one way is a
		// downgrade the other, while Same and Unknown are symmetric.
		if reverse := compareImages(newImage, oldImage); reverse != want {
			t.Fatalf("compareImages(%q, %q) = %q but compareImages(%q, %q) = %q, want %q",
				oldImage, newImage, got, newImage, oldImage, reverse, want)
		}

		// The migrate skip (R1) and the version policy must agree on what
		// counts as the same release.
		if same := sameRelease(oldImage, newImage); same != (got == supersetv1alpha1.UpgradeDirectionSame) {
			t.Fatalf("sameRelease(%q, %q) = %t but compareImages = %q", oldImage, newImage, same, got)
		}
	})
}
