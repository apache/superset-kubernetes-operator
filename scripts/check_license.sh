#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#


acquire_rat_jar () {

  URL="https://repo1.maven.org/maven2/org/apache/rat/apache-rat/${RAT_VERSION}/apache-rat-${RAT_VERSION}.jar"

  JAR="$rat_jar"

  # Download rat launch jar if it hasn't been downloaded yet
  if [ ! -f "$JAR" ]; then
    # Download
    printf "Attempting to fetch rat\n"
    JAR_DL="${JAR}.part"
    if [ $(command -v curl) ]; then
      curl -L --silent "${URL}" > "$JAR_DL"
    elif [ $(command -v wget) ]; then
      wget --quiet ${URL} -O "$JAR_DL"
    else
      printf "You do not have curl or wget installed, please install rat manually.\n"
      exit -1
    fi

    # Verify SHA256 before accepting the download.
    ACTUAL_SHA256=$(shasum -a 256 "$JAR_DL" | cut -d' ' -f1)
    if [ "$ACTUAL_SHA256" != "$RAT_SHA256" ]; then
      printf "SHA256 mismatch for apache-rat jar (expected %s, got %s)\n" "$RAT_SHA256" "$ACTUAL_SHA256"
      rm -f "$JAR_DL"
      exit 1
    fi

    mv "$JAR_DL" "$JAR"
  fi

  unzip -tq "$JAR" &> /dev/null
  if [ $? -ne 0 ]; then
    # We failed to download
    rm "$JAR"
    printf "Our attempt to download rat locally to ${JAR} failed. Please install rat manually.\n"
    exit -1
  fi
  printf "Done downloading.\n"
}

# Verify the cached jar against the in-repo pin on every invocation, not only
# at download time: the cache survives across runs, so a jar planted or
# replaced at the cache path after download would otherwise be executed
# without any integrity check.
verify_rat_jar () {
  local actual_sha256
  actual_sha256=$(shasum -a 256 "$rat_jar" | cut -d' ' -f1)
  if [ "$actual_sha256" != "$RAT_SHA256" ]; then
    printf "SHA256 mismatch for cached apache-rat jar at %s (expected %s, got %s). Delete it and re-run.\n" \
      "$rat_jar" "$RAT_SHA256" "$actual_sha256"
    exit 1
  fi
}

# Go to the project root directory
FWDIR="$(cd "`dirname "$0"`"/..; pwd)"
cd "$FWDIR"

# Cache under a user-owned directory. A fixed path in world-writable /tmp let
# any local user on a shared machine pre-plant a jar at the well-known path,
# which would then be executed under the victim's account.
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/superset-kubernetes-operator"

if test -x "$JAVA_HOME/bin/java"; then
    declare java_cmd="$JAVA_HOME/bin/java"
else
    declare java_cmd=java
fi

export RAT_VERSION=0.16.1
export RAT_SHA256=7021c0da25bf92539428427eefbfa1194673b7e4eea7688a17813cb075731431
export rat_jar="${CACHE_DIR}"/lib/apache-rat-${RAT_VERSION}.jar
mkdir -p "${CACHE_DIR}/lib"


[[ -f "$rat_jar" ]] || acquire_rat_jar || {
    echo "Download failed. Obtain the rat jar manually and place it at $rat_jar"
    exit 1
}

# Integrity-check the jar at use time, whether it was just downloaded or
# already cached from an earlier run.
verify_rat_jar

echo "Running license checks. This can take a while."

# Export only git-tracked files to a temp directory so Rat doesn't
# scan venv/, site/, bin/, or other untracked/ignored files.
RAT_WORKDIR=$(mktemp -d)
trap "rm -rf $RAT_WORKDIR" EXIT

git archive HEAD | tar -x -C "$RAT_WORKDIR"

# Remove generated files that carry no license header:
# - config/crd/bases/ and config/rbac/role.yaml are controller-gen output
#   (`make manifests`)
# - charts/superset-operator/crds/ are copies of the generated CRDs
#   (`make helm-sync-crds`)
rm -rf "$RAT_WORKDIR"/config/crd/bases
rm -f "$RAT_WORKDIR"/config/rbac/role.yaml
rm -rf "$RAT_WORKDIR"/charts/superset-operator/crds

# Rat skips hidden directories by default; scan them so .github/ and
# .devcontainer/ are checked too.
$java_cmd -jar "$rat_jar" --scan-hidden-directories -E "$FWDIR"/.rat-excludes -d "$RAT_WORKDIR" > rat-results.txt

if [ $? -ne 0 ]; then
   echo "RAT exited abnormally"
   exit 1
fi

ERRORS="$(cat rat-results.txt | grep -e "??")"

if test ! -z "$ERRORS"; then
    echo >&2 "Could not find Apache license headers in the following files:"
    echo >&2 "$ERRORS"
    echo >&2
    echo >&2 "Add the Apache license header to each file above, using the comment form for its file type."
    echo >&2 "For Go files, copy the header from hack/boilerplate.go.txt ('make generate' adds it only to generated files);"
    echo >&2 "other types are covered in docs/contributing/development-guidelines.md#license-headers."
    echo >&2 "If a file cannot carry a header (generated or binary), add its name to .rat-excludes instead."
    exit 1
else
    echo -e "RAT checks passed."
fi
