/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
(function () {
  "use strict";

  // Keep in sync with version-switcher.js (a unit test checks this).
  const VERSION_SEGMENT = /^(?:main|latest|[0-9]+\.[0-9]+)$/;
  const STORAGE_PREFIX = "superset-kubernetes-operator-docs-version:";
  const script = document.currentScript;
  if (!script || window.__versionSearchInstalled) return;
  window.__versionSearchInstalled = true;

  // <root>/[<version>/]javascripts/version-search.js -> <root>/
  const scriptURL = new URL(script.src);
  const parts = scriptURL.pathname.replace(/javascripts\/version-search\.js$/, "").split("/").filter(Boolean);
  if (VERSION_SEGMENT.test(parts[parts.length - 1] ?? "")) parts.pop();
  const rootURL = new URL(parts.map((part) => `${part}/`).join(""), `${scriptURL.origin}/`);
  const NativeXHR = window.XMLHttpRequest;

  // Segments of a URL's path below the site root.
  const segments = (url) => url.pathname.slice(rootURL.pathname.length).split("/").filter(Boolean);

  async function fetchJSON(path) {
    const response = await window.fetch(new URL(path, rootURL));
    if (!response.ok) throw new Error(`${path} returned ${response.status}`);
    return response.json();
  }

  function readPreferredVersion() {
    try {
      return window.sessionStorage.getItem(`${STORAGE_PREFIX}${rootURL.pathname}`);
    } catch (_error) {
      return null;
    }
  }

  // Versioned pages know their version from the URL. latest/ and shared pages use the manifest.
  async function selectedVersion() {
    const [first] = segments(new URL(window.location.href));
    const active = VERSION_SEGMENT.test(first ?? "") ? first : null;
    if (active && active !== "latest") return active;
    const versions = await fetchJSON("versions.json");
    const find = (name) =>
      name && versions.find((entry) => entry.version === name || (entry.aliases || []).includes(name));
    const preferred = active ? null : find(readPreferredVersion());
    return (preferred || find("latest") || versions[0])?.version;
  }

  async function tryFetchIndex(path) {
    try {
      return await fetchJSON(path);
    } catch (error) {
      console.warn(`version-search: could not load ${path}`, error);
      return null;
    }
  }

  // The theme resolves every location as new URL(`./${location}`, base), so locations
  // must stay relative: climb from base to the site root, then go down.
  async function loadMergedIndex(base) {
    const version = await selectedVersion();
    if (!version) throw new Error("no documentation version available");
    const [versioned, shared] = await Promise.all([
      tryFetchIndex(`${version}/search.json`),
      tryFetchIndex("search.json"),
    ]);
    if (!versioned && !shared) throw new Error("no search index could be loaded");
    const up = "../".repeat(segments(base).length);
    const relocate = (index, prefix) =>
      (index?.items ?? []).map((item) => ({ ...item, location: `${up}${prefix}${item.location ?? ""}` }));
    return {
      ...(versioned || shared),
      items: [...relocate(shared, ""), ...relocate(versioned, `${version}/`)],
    };
  }

  // The theme (checked: zensical-ui 0.0.41) requests search.json with XMLHttpRequest,
  // responseType "blob", and reads status and response on "load". Retest search on upgrades.
  window.XMLHttpRequest = class extends NativeXHR {
    constructor() {
      super();
      this._searchURL = null;
      this._request = 0; // bumped by open() and abort() so stale merges are dropped
    }

    open(method, url, ...args) {
      const target = new URL(url, document.baseURI);
      const isSearch =
        String(method).toUpperCase() === "GET" &&
        target.origin === rootURL.origin &&
        target.pathname.endsWith("/search.json");
      this._searchURL = isSearch ? target : null;
      this._request += 1;
      // Drop values served for an earlier search request so a reused object reads the native ones.
      delete this.status;
      delete this.response;
      super.open(method, url, ...args);
    }

    send(body) {
      if (!this._searchURL) return super.send(body);
      const request = this._request;
      loadMergedIndex(new URL(".", this._searchURL)).then(
        (index) => {
          if (request !== this._request) return;
          Object.defineProperties(this, {
            status: { value: 200, configurable: true },
            response: { value: new Blob([JSON.stringify(index)]), configurable: true },
          });
          this.dispatchEvent(new ProgressEvent("load"));
          this.dispatchEvent(new ProgressEvent("loadend"));
        },
        (error) => {
          console.warn("version-search: using the original search index", error);
          if (request === this._request) super.send(body);
        },
      );
    }

    abort() {
      this._request += 1;
      super.abort();
    }
  };
})();
