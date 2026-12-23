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
  if (!script) return;

  // <root>/[<version>/]javascripts/version-search.js -> <root>/
  const scriptURL = new URL(script.src);
  const parts = scriptURL.pathname.replace(/javascripts\/version-search\.js$/, "").split("/").filter(Boolean);
  if (parts.length && VERSION_SEGMENT.test(parts[parts.length - 1])) parts.pop();
  const rootURL = new URL(`/${parts.join("/")}${parts.length ? "/" : ""}`, scriptURL.origin);
  const originalFetch = window.fetch.bind(window);
  const NativeXHR = window.XMLHttpRequest;

  function currentVersion() {
    const segment = window.location.pathname.slice(rootURL.pathname.length).split("/")[0];
    return VERSION_SEGMENT.test(segment) ? segment : null;
  }

  async function fetchJSON(path) {
    const response = await originalFetch(new URL(path, rootURL));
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

  // Versioned pages know their version from the URL; latest/ resolves through the manifest
  // because it only holds redirect stubs. Shared pages use the remembered choice, else latest.
  async function selectedVersion(active) {
    if (active && active !== "latest") return active;
    const versions = await fetchJSON("versions.json");
    const find = (name) =>
      name && versions.find((entry) => entry.version === name || (entry.aliases || []).includes(name));
    const preferred = active === "latest" ? null : find(readPreferredVersion());
    return (preferred || find("latest") || versions[0])?.version;
  }

  const withPrefix = (items, prefix) =>
    (items || []).map((item) => ({ ...item, location: `${prefix}${item.location || ""}` }));

  // Locations are relative to the page's base: a versioned page reaches shared pages via "../",
  // a shared page reaches versioned pages via "<version>/".
  async function loadMergedIndex() {
    const active = currentVersion();
    const version = await selectedVersion(active);
    if (!version) throw new Error("no documentation version available");
    const results = await Promise.allSettled([fetchJSON(`${version}/search.json`), fetchJSON("search.json")]);
    const [versioned, shared] = results.map((result, index) => {
      if (result.status === "rejected") {
        const path = index === 0 ? `${version}/search.json` : "search.json";
        console.warn(`version-search: could not load ${path}; search results may be incomplete`, result.reason);
        return undefined;
      }
      return result.value;
    });
    const base = versioned || shared;
    if (!base) throw new Error("no search index could be loaded");
    return {
      ...base,
      items: [
        ...withPrefix(shared?.items, active ? "../" : ""),
        ...withPrefix(versioned?.items, active ? "" : `${version}/`),
      ],
    };
  }

  // The pinned bundle reads status and response after a "load" event.
  // If it starts reading readyState or responseText, define them here too.
  // On theme upgrades, smoke-test search on a shared and a versioned page: if the
  // bundle stops using XMLHttpRequest, this patch is silently bypassed.
  function respondWith(xhr, index) {
    const text = JSON.stringify(index);
    const type = xhr.responseType;
    const response =
      type === "json" ? index : type === "blob" ? new Blob([text], { type: "application/json" }) : text;
    Object.defineProperties(xhr, {
      status: { value: 200, configurable: true },
      response: { value: response, configurable: true },
    });
    for (const name of ["load", "loadend"]) xhr.dispatchEvent(new ProgressEvent(name));
  }

  function VersionAwareXHR() {
    const xhr = new NativeXHR();
    const nativeOpen = xhr.open.bind(xhr);
    const nativeSend = xhr.send.bind(xhr);
    const nativeAbort = xhr.abort.bind(xhr);
    const nativeSetRequestHeader = xhr.setRequestHeader.bind(xhr);
    let searchURL = null;
    let aborted = false;

    xhr.open = function (method, url, ...args) {
      const requestURL = new URL(url, document.baseURI);
      aborted = false;
      searchURL =
        method.toUpperCase() === "GET" &&
        requestURL.origin === rootURL.origin &&
        requestURL.pathname.endsWith("/search.json")
          ? requestURL
          : null;
      // An intercepted request is not opened natively unless we fall back to it.
      return searchURL ? undefined : nativeOpen(method, url, ...args);
    };
    // Headers are irrelevant for a static GET and would throw on an unopened XHR.
    xhr.setRequestHeader = (name, value) => (searchURL ? undefined : nativeSetRequestHeader(name, value));
    xhr.abort = function () {
      aborted = true;
      nativeAbort();
    };
    xhr.send = function (body) {
      if (!searchURL) return nativeSend(body);
      loadMergedIndex().then(
        (index) => {
          if (!aborted) respondWith(xhr, index);
        },
        (error) => {
          console.warn("version-search: using the original search index", error);
          if (aborted) return;
          nativeOpen("GET", searchURL.href, true); // listeners are already attached natively
          nativeSend(body);
        },
      );
    };
    return xhr;
  }

  VersionAwareXHR.prototype = NativeXHR.prototype;
  Object.setPrototypeOf(VersionAwareXHR, NativeXHR);
  window.XMLHttpRequest = VersionAwareXHR;
})();
