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

	"github.com/stretchr/testify/assert"
)

func TestImageRef(t *testing.T) {
	assert.Equal(t, "docker.io/superset:4.0.0", ImageRef("docker.io/superset", "4.0.0"))
	assert.Equal(t, "ghcr.io/apache/superset:latest", ImageRef("ghcr.io/apache/superset", "latest"))
}

func TestParseSupersetVersion(t *testing.T) {
	// want is the normalized SemVer string, or "" when the tag doesn't name a
	// release and must be treated as Unknown.
	tests := []struct {
		tag  string
		want string
	}{
		{tag: "6.0.0", want: "6.0.0"},
		{tag: "v6.0.0", want: "6.0.0"},
		{tag: "6.0.0-dev", want: "6.0.0"},
		{tag: "6.0.0-lean", want: "6.0.0"},
		{tag: "6.0.0-arm", want: "6.0.0"},
		{tag: "6.0.0-py310", want: "6.0.0"},
		{tag: "6.0.0-py312", want: "6.0.0"},
		{tag: "6.0.0-dev-arm", want: "6.0.0"},
		{tag: "v6.0.0-py311-dev", want: "6.0.0"},
		{tag: "6.0.0rc4", want: "6.0.0-rc.4"},
		{tag: "6.0.1rc1-dev", want: "6.0.1-rc.1"},
		{tag: "6.0.0-websocket", want: ""},
		{tag: "6.0.0-dockerize", want: ""},
		{tag: "6.0.0-beta", want: ""},
		{tag: "6.0.0+build.1", want: ""},
		{tag: "latest", want: ""},
		{tag: "latest-dev", want: ""},
		{tag: "master", want: ""},
		{tag: "7a46732", want: ""},
		// An all-digit short SHA or a date stamp must not parse as a huge major
		// version; strict parsing requires MAJOR.MINOR.PATCH.
		{tag: "1234567", want: ""},
		{tag: "20260601", want: ""},
		{tag: "6.0", want: ""},
		{tag: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.tag, func(t *testing.T) {
			version, ok := parseSupersetVersion(tt.tag)
			if tt.want == "" {
				assert.False(t, ok)
				return
			}
			if assert.True(t, ok) {
				assert.Equal(t, tt.want, version.String())
			}
		})
	}
}

func TestSameRelease(t *testing.T) {
	tests := []struct {
		name   string
		imageA string
		imageB string
		want   bool
	}{
		{name: "python variant", imageA: "apache/superset:6.0.0", imageB: "apache/superset:6.0.0-py312", want: true},
		{name: "v prefix", imageA: "apache/superset:6.0.0", imageB: "apache/superset:v6.0.0", want: true},
		{name: "dev variant", imageA: "apache/superset:6.0.0", imageB: "apache/superset:6.0.0-dev", want: true},
		{name: "registry with port", imageA: "localhost:5000/superset:6.0.0", imageB: "localhost:5000/superset:6.0.0-lean", want: true},
		{name: "release candidate to release", imageA: "apache/superset:6.0.0rc4", imageB: "apache/superset:6.0.0", want: false},
		{name: "release to next candidate", imageA: "apache/superset:6.0.0", imageB: "apache/superset:6.0.1rc1", want: false},
		{name: "downgrade", imageA: "apache/superset:6.1.0", imageB: "apache/superset:6.0.0", want: false},
		{name: "unknown suffix", imageA: "apache/superset:6.0.0", imageB: "apache/superset:6.0.0-websocket", want: false},
		{name: "latest", imageA: "apache/superset:6.0.0", imageB: "apache/superset:latest", want: false},
		{name: "same unparseable tag", imageA: "apache/superset:7a46732", imageB: "apache/superset:7a46732", want: false},
		{name: "date stamps", imageA: "apache/superset:20260601", imageB: "apache/superset:20260701", want: false},
		{name: "mirror repository", imageA: "apache/superset:6.0.0", imageB: "mirror.example.com/superset:6.0.0", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sameRelease(tt.imageA, tt.imageB))
		})
	}
}

func TestCompareImages(t *testing.T) {
	tests := []struct {
		name, oldImage, newImage string
		want                     ImageChange
	}{
		{"patch upgrade", "apache/superset:6.0.0", "apache/superset:6.0.1", ImageChangeUpgrade},
		{"major upgrade", "apache/superset:5.0.0", "apache/superset:6.0.0", ImageChangeUpgrade},
		{"rc to release", "apache/superset:6.0.0rc4", "apache/superset:6.0.0", ImageChangeUpgrade},
		{"rc numeric order", "apache/superset:6.0.0rc9", "apache/superset:6.0.0rc10", ImageChangeUpgrade},
		{"minor downgrade", "apache/superset:6.1.0", "apache/superset:6.0.0", ImageChangeDowngrade},
		{"release to rc", "apache/superset:6.0.0", "apache/superset:6.0.0rc4", ImageChangeDowngrade},
		{"variant same", "apache/superset:6.0.0", "apache/superset:6.0.0-py312", ImageChangeSame},
		{"v prefix same", "apache/superset:v6.0.0", "apache/superset:6.0.0-dev", ImageChangeSame},
		{"port registry", "localhost:5000/superset:6.1.0", "localhost:5000/superset:6.0.0", ImageChangeDowngrade},
		{"first install", "", "apache/superset:6.0.0", ImageChangeUnknown},
		{"sha target", "apache/superset:6.0.0", "apache/superset:7a46732", ImageChangeUnknown},
		{"sha to sha", "apache/superset:7a46732", "apache/superset:7a46732", ImageChangeUnknown},
		{"latest", "apache/superset:latest", "apache/superset:6.0.0", ImageChangeUnknown},
		{"numeric sha", "apache/superset:6.0.0", "apache/superset:1234567", ImageChangeUnknown},
		{"unknown suffix", "apache/superset:6.1.0", "apache/superset:6.0.0-websocket", ImageChangeUnknown},
		{"mirror repo", "apache/superset:6.1.0", "mirror.example.com/superset:6.0.0", ImageChangeUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, compareImages(tt.oldImage, tt.newImage))
		})
	}
}

func TestDetectDowngrade(t *testing.T) {
	assert.True(t, detectDowngrade("apache/superset:6.1.0", "apache/superset:6.0.0"))
	assert.False(t, detectDowngrade("apache/superset:6.0.0", "apache/superset:6.1.0"))
	assert.False(t, detectDowngrade("apache/superset:6.1.0", "apache/superset:7a46732"))
	assert.False(t, detectDowngrade("", "apache/superset:6.0.0"))
}
