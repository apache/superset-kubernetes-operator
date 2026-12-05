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
	"regexp"
	"strings"

	"github.com/Masterminds/semver/v3"
)

// buildVariantSuffix matches one trailing build-variant suffix that the
// apache/superset images append to a release tag (6.0.0-dev, 6.0.0-py312,
// 6.0.0-lean, 6.0.0-arm). Variants of one release share its database schema.
var buildVariantSuffix = regexp.MustCompile(`-(dev|lean|arm|py3[0-9]{2})$`)

// releaseCandidate matches the Python-style release-candidate tags Superset
// publishes (6.0.0rc4) so they can be rewritten as SemVer prereleases.
var releaseCandidate = regexp.MustCompile(`^([0-9]+\.[0-9]+\.[0-9]+)rc([0-9]+)$`)

// releaseCandidatePrerelease is the only prerelease a parsed tag may carry.
var releaseCandidatePrerelease = regexp.MustCompile(`^rc\.[0-9]+$`)

// parseSupersetVersion parses a Superset image tag into the release it was
// built from. It strips a leading "v" and any build-variant suffixes, and
// rewrites "rcN" as the SemVer prerelease "-rc.N". It returns false for tags
// that don't name a release: latest, master, commit SHAs, date stamps, and
// suffixes outside the known build variants (such as -websocket).
func parseSupersetVersion(tag string) (*semver.Version, bool) {
	tag = strings.TrimPrefix(tag, "v")
	for {
		trimmed := buildVariantSuffix.ReplaceAllString(tag, "")
		if trimmed == tag {
			break
		}
		tag = trimmed
	}
	tag = releaseCandidate.ReplaceAllString(tag, "$1-rc.$2")

	// StrictNewVersion requires a full MAJOR.MINOR.PATCH, so an all-digit
	// short SHA or a date stamp can't parse as a huge major version.
	version, err := semver.StrictNewVersion(tag)
	if err != nil {
		return nil, false
	}
	if version.Metadata() != "" {
		return nil, false
	}
	if pre := version.Prerelease(); pre != "" && !releaseCandidatePrerelease.MatchString(pre) {
		return nil, false
	}
	return version, true
}

// sameRelease reports whether two lifecycle image references come from the
// same repository and their tags parse to the same Superset release, such as
// apache/superset:6.0.0 and apache/superset:6.0.0-py312. Images whose release
// can't be determined are never the same release.
func sameRelease(imageA, imageB string) bool {
	if repoFromImageRef(imageA) != repoFromImageRef(imageB) {
		return false
	}
	versionA, okA := parseSupersetVersion(tagFromImageRef(imageA))
	versionB, okB := parseSupersetVersion(tagFromImageRef(imageB))
	return okA && okB && versionA.Equal(versionB)
}

// ImageChange classifies how a lifecycle image change moves the Superset
// release. It is the outcome of compareImages.
type ImageChange string

const (
	// ImageChangeSame: both images are the same Superset release, e.g.
	// 6.0.0 → 6.0.0-py312.
	ImageChangeSame ImageChange = "Same"
	// ImageChangeUpgrade: the new image is a later release than the old one.
	ImageChangeUpgrade ImageChange = "Upgrade"
	// ImageChangeDowngrade: the new image is an earlier release than the old one.
	ImageChangeDowngrade ImageChange = "Downgrade"
	// ImageChangeUnknown: the direction can't be determined, because a tag
	// isn't a Superset release (SHA, latest, date stamp, unknown suffix), the
	// repositories differ, or there is no previous image.
	ImageChangeUnknown ImageChange = "Unknown"
)

// compareImages reports how moving the lifecycle image from oldImage to
// newImage changes the Superset release. It only returns a definite answer
// when both images come from the same repository and both tags parse as
// Superset releases (see parseSupersetVersion); every other case is
// ImageChangeUnknown, so callers can't mistake a non-SemVer tag for a
// downgrade.
func compareImages(oldImage, newImage string) ImageChange {
	if oldImage == "" || newImage == "" {
		return ImageChangeUnknown
	}
	if repoFromImageRef(oldImage) != repoFromImageRef(newImage) {
		return ImageChangeUnknown
	}
	oldVersion, okOld := parseSupersetVersion(tagFromImageRef(oldImage))
	newVersion, okNew := parseSupersetVersion(tagFromImageRef(newImage))
	if !okOld || !okNew {
		return ImageChangeUnknown
	}
	switch newVersion.Compare(oldVersion) {
	case 1:
		return ImageChangeUpgrade
	case -1:
		return ImageChangeDowngrade
	default:
		return ImageChangeSame
	}
}

// detectDowngrade reports whether moving from previousImage to targetImage
// is a confirmed downgrade. Unknown comparisons are never downgrades, so a
// version policy built on this can't block or warn on tags it can't order.
func detectDowngrade(previousImage, targetImage string) bool {
	return compareImages(previousImage, targetImage) == ImageChangeDowngrade
}


// ImageRef returns the canonical "repository:tag" string for an image.
func ImageRef(repository, tag string) string {
	return repository + ":" + tag
}
