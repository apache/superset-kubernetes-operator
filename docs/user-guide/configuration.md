<!--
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
-->

# Configuration

This guide covers the full configuration reference for the Superset operator. For installation instructions, see [Installation](installation.md). For lifecycle (migrations, upgrades), see [Lifecycle](lifecycle.md).

## Environment Mode

The `environment` field controls validation strictness (enforced by [CEL](https://kubernetes.io/docs/reference/using-api/cel/) rules in the CRD schema):

- **`Production`** (default) — inline `secretKey`, `previousSecretKey`, `metastore.uri`, `metastore.password`, `valkey.password`, and `websocketServer.config` are rejected by CRD validation. Use the corresponding `*From` fields (`secretKeyFrom`, `previousSecretKeyFrom`, `metastore.uriFrom`, `metastore.passwordFrom`, `valkey.passwordFrom`, `websocketServer.configFrom`) to reference Kubernetes Secrets.
- **`Staging`** — same secret restrictions as Production, but allows `lifecycle.seed` for database seeding from an external source. `lifecycle.seed.source.password` must still be supplied via `passwordFrom`.
- **`Development`** — allows plain-text `secretKey`, `previousSecretKey`, `metastore.uri`, `metastore.password`, `valkey.password`, `websocketServer.config`, and `lifecycle.seed.source.password` directly in the CR for quick local development. Also permits `lifecycle.seed`, `lifecycle.init.adminUser`, and `lifecycle.init.loadExamples`.

### Dev Mode Example

```yaml
spec:
  environment: Development
  image:
    tag: "6.1.0-dev"
  secretKey: thisIsNotSecure_changeInProduction!
  metastore:
    uri: postgresql+psycopg2://superset:superset@postgres:5432/superset
  featureFlags:
    ENABLE_TEMPLATE_PROCESSING: true
  webServer: {}
  lifecycle:
    init:
      adminUser: {}
      loadExamples: true
```

### Prod Mode Example

Use `secretKeyFrom` and `metastore.uriFrom` to reference Kubernetes Secrets. The operator injects the corresponding env vars with `valueFrom.secretKeyRef`:

```yaml
spec:
  image:
    tag: "6.1.0"
  secretKeyFrom:
    name: superset-secret
    key: secret-key
  metastore:
    uriFrom:
      name: db-credentials
      key: connection-string
  featureFlags:
    ENABLE_TEMPLATE_PROCESSING: true
    ALERT_REPORTS: true
  config: |
    ROW_LIMIT = 10000
  webServer: {}
```

## Log Levels

`spec.logLevel` sets the default log level for Superset workloads and lifecycle tasks managed by the operator. A component-level `logLevel` overrides the top-level value for that component. `spec.lifecycle.logLevel` similarly overrides the top-level value for lifecycle tasks.

If no applicable field is set, the operator uses `info` at runtime.

Because the operator always sets `LOG_LEVEL`, `FLASK_DEBUG=1` no longer turns on debug logging as it does in Superset's default config. Set `logLevel: debug` instead.

```yaml
spec:
  logLevel: warning

  webServer:
    logLevel: debug       # web server uses debug

  celeryWorker: {}        # uses warning

  lifecycle:
    logLevel: error       # lifecycle tasks use error
```

The typed `logLevel` field is separate from component-specific configuration fields that may also be named `logLevel`, such as `websocketServer.config.logLevel`. The typed field is the operator's common control; a nested field belongs to that component's native configuration.

For Python components and lifecycle tasks, component-specific configuration is applied after the operator-generated configuration, so an explicit `LOG_LEVEL` assignment overrides the typed `logLevel` field.

The typed `logLevel` field applies only to Python components and lifecycle tasks. The websocket server has no typed `logLevel` field; set its level with `websocketServer.config.logLevel`. The web server's Gunicorn process log level is set separately with `webServer.gunicorn.logLevel` (see [Gunicorn Configuration](#gunicorn-configuration)).

The operator maps the resolved value to each component's native logging mechanism:

| Component | Mechanism | Notes |
|---|---|---|
| Python components and lifecycle tasks | `LOG_LEVEL` in rendered `superset_config.py` | Generated before `spec.config` and component configuration, so an explicit `LOG_LEVEL` assignment there overrides the typed `logLevel`. |
| Celery worker and Celery Beat | `--loglevel=<level>` | Celery overrides the root logger level at startup, so the command-line option is also required. |
| Celery Flower | `FLOWER_LOGGING` | Tornado's logging setup overrides the root logger level at startup, so the level must also be set through Flower's logging option. |

If a component uses a custom command (e.g. webserver), that command is responsible for consuming the injected logging environment variables or configuring logging itself. The operator does not modify custom commands to add runtime-specific logging arguments.

### Debug Logging Outside Development

Debug logs can include request details and other sensitive data. When any resolved `logLevel` is `debug` and `environment` is not `Development` (including `Staging`), the operator sets a `DebugLogging` condition on the `Superset` status. The condition message lists the affected components (and `lifecycle` for lifecycle tasks). The operator also emits a `DebugLogging` Warning Event when the condition first appears. The condition is removed when debug logging is turned off, and it does not affect `Ready` or `Available`.

```bash
kubectl get superset my-superset -o jsonpath='{.status.conditions[?(@.type=="DebugLogging")].message}'
```

Only the typed `logLevel` fields are checked. A `LOG_LEVEL = "DEBUG"` assignment in `config` or component level configuration is not detected.

## Image

`spec.image` sets the Superset image for all Python components. `repository` defaults to the official Superset image; `tag` is required — set it to the release you want:

```yaml
spec:
  image:
    repository: apachesuperset.docker.scarf.sh/apache/superset  # default
    tag: "6.1.0"
```

**Pin an explicit release tag — avoid mutable tags such as `latest`.** Beyond the usual reasons (reproducible rollouts, no surprise upgrades), the operator keys the migrate task off the resolved `repository:tag` string: repointing a mutable tag at a new build leaves the string unchanged, so `superset db upgrade` does **not** run and the schema silently drifts from the running code. Distinct, immutable release tags keep upgrades — and their migrations — deterministic. See [Lifecycle › Changing the image tag](lifecycle.md#changing-the-image-tag).

## Metastore

The `metastore` field provides database connection configuration. There are two modes:

**Passthrough URI** — provide the full SQLAlchemy connection string. In Development mode, use `uri` inline. In Staging or Production, use `uriFrom` to reference a Kubernetes Secret:

```yaml
# Development mode: inline URI
spec:
  environment: Development
  metastore:
    uri: postgresql+psycopg2://superset:superset@postgres:5432/superset
```

```yaml
# Staging/Production: URI from Secret
spec:
  metastore:
    uriFrom:
      name: db-credentials
      key: connection-string
```

`uri` and `uriFrom` are mutually exclusive with each other and with the structured fields below.

**Structured fields** — the operator sets individual env vars (`SUPERSET_OPERATOR__DB_HOST`, `SUPERSET_OPERATOR__DB_PORT`, `SUPERSET_OPERATOR__DB_NAME`, `SUPERSET_OPERATOR__DB_USER`, `SUPERSET_OPERATOR__DB_PASS`) that the generated config assembles into a connection URI. Every connection field can come from a Secret key. This composes with database operators and infrastructure provisioners that publish connection details in Secrets, even when endpoint data and credentials are owned separately:

In this context, a Secret is also a Kubernetes-native container for provisioner output; it does not imply that every referenced value is sensitive. Fields such as host, port, and database remain valid as literals, while their `From` counterparts allow the `Superset` resource to consume values that are only known after another controller reconciles them.

```yaml
# Development mode: inline password
spec:
  environment: Development
  metastore:
    type: PostgreSQL
    host: db.example.com
    port: 5432
    database: superset
    username: superset
    password: secret
```

```yaml
# Staging/Production: provisioner-owned connection details from Secret keys
spec:
  metastore:
    type: PostgreSQL
    hostFrom:
      name: db-connection
      key: host
    portFrom:
      name: db-connection
      key: port
    databaseFrom:
      name: db-connection
      key: dbname
    usernameFrom:
      name: db-connection
      key: user
    passwordFrom:
      name: db-credentials
      key: password
```

Each literal and its `From` counterpart are mutually exclusive. `portFrom` must reference a decimal port string. When neither `port` nor `portFrom` is set, the port defaults to 5432 for PostgreSQL or 3306 for MySQL. Secret values are resolved by the kubelet and never enter the generated ConfigMap.

Changing a selector's Secret name or key changes the `Superset` resource and updates the relevant workloads. Updating data behind an unchanged selector is deliberately invisible to the operator because it does not read Secrets. After such a rotation, change `spec.forceReload` to restart component pods. If `createDatabase` or migrations must run against the new value, also change `spec.lifecycle.migrate.trigger`; `forceReload` does not rerun lifecycle tasks.

Structured mode defaults to `postgresql+psycopg2` for PostgreSQL and `mysql+mysqldb` for MySQL. The operator only selects the SQLAlchemy scheme; it does not install Python driver packages into the Superset image. The official lean Superset images do not include database drivers, so production images should add the driver package required by the selected scheme. For the default MySQL scheme, install `mysqlclient`; for the default PostgreSQL scheme, install `psycopg2` or a compatible package. See Superset's
[Docker Builds](https://superset.apache.org/admin-docs/installation/docker-builds/#build-presets)
and [MySQL](https://superset.apache.org/user-docs/databases/supported/mysql/) docs for the upstream driver guidance. If your image installs a different SQLAlchemy driver, set `metastore.driver`:

```yaml
spec:
  metastore:
    type: MySQL
    driver: pymysql
    host: mysql.example.com
    database: superset
    username: superset
    passwordFrom:
      name: db-credentials
      key: password
```

### Auto-creating the database

Setting `metastore.createDatabase: true` instructs the operator to attach a one-shot init container to the migrate Job that issues `CREATE DATABASE` against the server before `superset db upgrade` runs. The step is idempotent — existing databases are detected and the init container exits cleanly, so re-applying or re-running migrations is safe.

```yaml
spec:
  metastore:
    type: PostgreSQL
    host: db.example.com
    database: superset
    username: superset
    passwordFrom:
      name: db-credentials
      key: password
    createDatabase: true
```

Requirements and caveats:

- **Structured metastore only.** Rejected by CRD validation when `uri` or `uriFrom` is set — the operator needs the individual host/database/username fields to issue admin-level statements.
- **Privileges.** The configured metastore user must have `CREATEDB` (PostgreSQL) or `CREATE` (MySQL) privilege on the server. The init container connects to the `postgres` admin database (PostgreSQL) or runs `CREATE DATABASE IF NOT EXISTS` (MySQL).
- **Init container image.** The operator uses `postgres:17-alpine` or `mysql:8.4` (matching the seed task) — the Superset image is not assumed to ship database client tools.
- **Resources and securityContext are inherited from `spec.lifecycle.podTemplate.container`.** Whatever you set on `spec.lifecycle.podTemplate.container.resources` and `spec.lifecycle.podTemplate.container.securityContext` is applied to the create-database init container. This lets you satisfy strict admission policies (Pod Security Standards `restricted`, Kyverno, OPA) without a dedicated knob. The init container also defaults to a non-root UID (matching its DB-tool image), so it starts cleanly under a pod-level `runAsNonRoot: true` even when you don't pin a UID — an explicit `runAsUser` at the pod or container level is always respected.
- **Redundant with `lifecycle.seed`.** Seed already drops and re-creates its target database every time it runs, so toggling `createDatabase` on alongside seed is harmless but does no extra work in practice — the init container detects the existing database (created by seed) and no-ops.

## Valkey

The `valkey` field configures Valkey (or Redis) as the cache backend, Celery message broker, and SQL Lab results backend. Setting `valkey.host` or `valkey.hostFrom` auto-generates all cache, Celery, and results backend configuration with sensible defaults:

```yaml
# Minimal: one field configures everything
spec:
  valkey:
    host: valkey.default.svc
```

This generates a `superset_config.py` with `CACHE_CONFIG`, `DATA_CACHE_CONFIG`, `FILTER_STATE_CACHE_CONFIG`, `EXPLORE_FORM_DATA_CACHE_CONFIG`, `THUMBNAIL_CACHE_CONFIG`, `DISTRIBUTED_COORDINATION_CONFIG`, a connectivity-only `CeleryConfig`, and `RESULTS_BACKEND` — each cache section backed by a separate Valkey database for isolation (Celery broker and result backend share database 0 by default). Celery application behavior such as imports, task routes, and beat schedules remains explicit Python config.

**Default database assignments:**

| Section | Superset Config Key | Valkey DB | Key Prefix | Timeout |
|---|---|---|---|---|
| `cache` | `CACHE_CONFIG` | 1 | `superset_` | 300s |
| `dataCache` | `DATA_CACHE_CONFIG` | 2 | `superset_data_` | 86400s |
| `filterStateCache` | `FILTER_STATE_CACHE_CONFIG` | 3 | `superset_filter_` | 3600s |
| `exploreFormDataCache` | `EXPLORE_FORM_DATA_CACHE_CONFIG` | 4 | `superset_explore_` | 3600s |
| `thumbnailCache` | `THUMBNAIL_CACHE_CONFIG` | 5 | `superset_thumbnail_` | 3600s |
| `distributedCoordination` | `DISTRIBUTED_COORDINATION_CONFIG` | 7 | `coordination_` | 300s |
| `celeryBroker` | `CeleryConfig.broker_url` | 0 | — | — |
| `celeryResultBackend` | `CeleryConfig.result_backend` | 0 | — | — |
| `resultsBackend` | `RESULTS_BACKEND` | 6 | `superset_results_` | — |

`distributedCoordination` (`DISTRIBUTED_COORDINATION_CONFIG`) backs Superset's real-time pub/sub messaging, atomic distributed locks (Redis `SET NX EX`), and Global Task Framework signaling. It is recommended for production deployments and will eventually replace `GLOBAL_ASYNC_QUERIES_CACHE_BACKEND` as the standard signaling backend.

**Instance-scoped key prefixes.** Every rendered `CACHE_KEY_PREFIX` (and the results backend's `key_prefix`) is automatically prefixed with the parent CR name at runtime — e.g. a `Superset` named `prod` produces `prod_superset_`, `prod_superset_data_`, `prod_coordination_`, etc. This prevents key collisions when multiple Superset deployments share a single Valkey instance. The prefix value you set on a section is appended after the instance name; setting `keyPrefix: "myapp_"` on `cache` yields `prod_myapp_`.

Each section can be individually tuned or disabled:

```yaml
spec:
  valkey:
    host: valkey.default.svc
    port: 6380
    passwordFrom:
      name: valkey-credentials
      key: password
    cache:
      defaultTimeout: 600
    dataCache:
      database: 10
      defaultTimeout: 43200
    filterStateCache:
      disabled: true    # fall back to Superset's built-in default
    celeryBroker:
      database: 14
    celeryResultBackend:
      database: 15
```

In Development mode, `valkey.password` can be set inline. In Staging or Production, use `valkey.passwordFrom` to reference a Kubernetes Secret — the operator injects the password via `valueFrom.secretKeyRef`.

Managed Valkey or Redis services can supply every connection field through Secret keys:

```yaml
spec:
  valkey:
    hostFrom:
      name: valkey-connection
      key: endpoint
    portFrom:
      name: valkey-connection
      key: port
    usernameFrom:
      name: valkey-connection
      key: username
    passwordFrom:
      name: valkey-connection
      key: password
```

Each literal and its `From` counterpart are mutually exclusive. `portFrom` must reference a decimal port string. When neither `port` nor `portFrom` is set, the runtime default is `6379`. Secret values are resolved by the kubelet and never enter the generated ConfigMap.

Changing a selector's Secret name or key updates the relevant workloads. Updating data behind the same selector does not trigger a rollout; change `spec.forceReload` so component pods pick up the new values. Lifecycle tasks are not rerun by `forceReload`; change the appropriate task's `trigger` when a rotated value must be consumed by a new task Job.

### SSL/TLS

Enable SSL by setting the `ssl` field. For simple SSL (encrypted connection, no client certificates), set `ssl: {}`. For mTLS, provide certificate file paths:

```yaml
spec:
  valkey:
    host: valkey.default.svc
    passwordFrom:
      name: valkey-credentials
      key: password
    ssl:
      certRequired: required   # "required" (default), "optional", or "none"
      keyFile: /mnt/tls/client.key.pem
      certFile: /mnt/tls/client.crt.pem
      caCertFile: /mnt/tls/ca.pem
```

Mount the certificate files via the top-level `podTemplate` so they are available to all components:

```yaml
spec:
  podTemplate:
    volumes:
      - name: valkey-tls
        secret:
          secretName: valkey-tls-certs
    container:
      volumeMounts:
        - name: valkey-tls
          mountPath: /mnt/tls
          readOnly: true
  valkey:
    host: valkey.default.svc
    ssl:
      keyFile: /mnt/tls/tls.key
      certFile: /mnt/tls/tls.crt
      caCertFile: /mnt/tls/ca.crt
```

## Reserved Environment Variables

The operator sets certain env vars automatically based on the CR spec. These are organized into tiers:

| Env Var | Tier | Set by | Description |
|---|---|---|---|
| `SUPERSET_OPERATOR__INSTANCE_NAME` | Operator-internal | Operator (from parent CR `metadata.name`) | Parent CR name; available for use in raw `spec.config` (e.g. instance-scoped Celery queue names) |
| `SUPERSET_OPERATOR__SECRET_KEY` | Operator-internal | Operator (from `secretKey` or `secretKeyFrom`) | Superset session signing key |
| `SUPERSET_OPERATOR__PREVIOUS_SECRET_KEY` | Operator-internal | Operator (from `previousSecretKey` or `previousSecretKeyFrom`) | Previous signing key used during secret key rotation |
| `SUPERSET_OPERATOR__DB_URI` | Operator-internal | Operator (from `metastore.uri` or `metastore.uriFrom`) | Full database connection URI |
| `SUPERSET_OPERATOR__DB_HOST`, `SUPERSET_OPERATOR__DB_PORT`, `SUPERSET_OPERATOR__DB_NAME` | Operator-internal | Operator (structured metastore) | Database connection fields |
| `SUPERSET_OPERATOR__DB_USER`, `SUPERSET_OPERATOR__DB_PASS` | Operator-internal | Operator (from metastore structured fields or `passwordFrom`) | Database credentials |
| `SUPERSET_OPERATOR__VALKEY_HOST`, `SUPERSET_OPERATOR__VALKEY_PORT` | Operator-internal | Operator (from `valkey`) | Valkey connection fields |
| `SUPERSET_OPERATOR__VALKEY_USER` | Operator-internal | Operator (from `valkey.username` or `valkey.usernameFrom`) | Valkey ACL username |
| `SUPERSET_OPERATOR__VALKEY_PASS` | Operator-internal | Operator (from `valkey.password` or `valkey.passwordFrom`) | Valkey password |
| `SUPERSET_OPERATOR__FLOWER_URL_PREFIX` | Operator-internal | Operator (from `celeryFlower.service.gatewayPath`, default `/flower`) | Flower URL prefix |
| `SUPERSET_OPERATOR__FORCE_RELOAD` | Operator-internal | Operator (from `spec.forceReload`) | Triggers rolling restart |
| `SUPERSET_OPERATOR__LOG_LEVEL` | Operator-internal | Operator (from the resolved level, Python components and lifecycle tasks) | Read by the generated `superset_config.py` as Python `LOG_LEVEL` |
| `SERVER_WORKER_AMOUNT`, `SERVER_THREADS_AMOUNT`, `SERVER_WORKER_CLASS`, `GUNICORN_TIMEOUT`, `GUNICORN_KEEPALIVE`, `WORKER_MAX_REQUESTS`, `WORKER_MAX_REQUESTS_JITTER`, `SERVER_LIMIT_REQUEST_LINE`, `SERVER_LIMIT_REQUEST_FIELD_SIZE`, `GUNICORN_LOGLEVEL` | Standard | Operator (from `webServer.gunicorn`, web server only, skipped when `preset: disabled`) | Gunicorn settings read by `run-server.sh` |
| `FLOWER_LOGGING` | Standard | Operator (from the resolved `spec.logLevel` or `celeryFlower.logLevel`, Celery Flower only) | Flower logging level; overrides the root logger level, so it must match the rendered `LOG_LEVEL` |

Operator-set env vars are merged after `podTemplate.container.env`, so a user-defined env var with the same name is overridden and the operator logs `operator env var overrides user-specified value`. Use the matching CRD field instead, for example `webServer.gunicorn.workers` rather than `SERVER_WORKER_AMOUNT`.

The web server port is not an env var. The operator writes `SUPERSET_WEBSERVER_PORT = 8088` directly into the web server's `superset_config.py`.

The operator does **not** set `PYTHONPATH` — it relies on the upstream Superset image's default (which already includes `/app/pythonpath`, where the operator mounts the rendered `superset_config.py`). Custom images must preserve this entry on `PYTHONPATH` for the rendered config to be picked up.

**Tier descriptions:**

- **Operator-internal transport vars** (`SUPERSET_OPERATOR__` prefix) are used by the operator to pass values into the rendered `superset_config.py`. They are not recognized by Superset directly — the operator renders them as Python assignments (e.g., `SECRET_KEY = os.environ['SUPERSET_OPERATOR__SECRET_KEY']`).
- **Standard env vars** have no special prefix.

**Which env vars are set per metastore mode:**

| Env Var | `metastore.uri` | `metastore.uriFrom` | Structured (`host`, ...) |
|---|:---:|:---:|:---:|
| `SUPERSET_OPERATOR__DB_URI`  | Set (plain text) | Set (`valueFrom`) | — |
| `SUPERSET_OPERATOR__DB_HOST` | — | — | Set |
| `SUPERSET_OPERATOR__DB_PORT` | — | — | Set |
| `SUPERSET_OPERATOR__DB_NAME` | — | — | Set (from `database` or `databaseFrom`) |
| `SUPERSET_OPERATOR__DB_USER` | — | — | Set (from `username` or `usernameFrom`) |
| `SUPERSET_OPERATOR__DB_PASS` | — | — | Set (plain text or `valueFrom`) |

In both passthrough and structured modes, the operator renders `SQLALCHEMY_DATABASE_URI` in `superset_config.py` from the operator-internal env vars. Passthrough mode reads from `SUPERSET_OPERATOR__DB_URI`, while structured mode assembles an f-string URI from the `SUPERSET_OPERATOR__DB_*` env vars.

**Which env vars are set when `valkey` is configured:**

| Env Var | Set when |
|---|---|
| `SUPERSET_OPERATOR__VALKEY_HOST` | Always (from `valkey.host` or `valkey.hostFrom`) |
| `SUPERSET_OPERATOR__VALKEY_PORT` | Always (from `valkey.port` or `valkey.portFrom`, default 6379) |
| `SUPERSET_OPERATOR__VALKEY_USER` | `valkey.username` or `valkey.usernameFrom` is set |
| `SUPERSET_OPERATOR__VALKEY_PASS` | `valkey.password` (dev, plain text) or `valkey.passwordFrom` (prod, `valueFrom`) |

## Custom Python Config

The `config` field accepts raw Python that is appended after the operator-generated config. It is available at the top level (base config, shared by all Python components) and per component (component config).

The operator exposes a curated set of knobs as typed CRD fields — Kubernetes resources, Kubernetes Secret references, and managed connectivity that the operator can safely validate and wire across components (for example metastore URIs, Valkey-backed caches, Celery broker/backend URLs, lifecycle gating, feature presets, and log levels). Application behavior stays in `config` as Python. Over time, settings that prove broadly useful or error-prone may graduate from raw Python to typed fields. See [Configuration Philosophy](../architecture/overview.md#configuration-philosophy-typed-fields-vs-raw-python) for the rationale.

```yaml
spec:
  # Base config: appended to ALL Python components
  config: |
    ROW_LIMIT = 10000

  # Component config: appended after base config for this component only
  celeryWorker:
    config: |
      CELERY_ANNOTATIONS = {"tasks.add": {"rate_limit": "10/s"}}
```

Both fields are **concatenated**, not mutually exclusive. In this example, the celery worker's `superset_config.py` contains the operator-generated configs (`SECRET_KEY`, structured DB URI if applicable), then the base config (`ROW_LIMIT`), then the component config (`CELERY_ANNOTATIONS`). The web server receives only the operator-generated configs and the base config, since it has no component-specific `config` field set.

See [Config Rendering Pipeline](../architecture/overview.md#config-rendering-pipeline) for the full rendering order and an example of the generated output.

## Extensions

Superset loads extension bundles (`.supx` files) from the directory configured by `EXTENSIONS_PATH` in `superset_config.py`. The operator does not currently provide a typed extension field. Use one of two deployment patterns.

### Bake Extensions Into The Image

Build a Superset image that already contains the extension bundles, then point `EXTENSIONS_PATH` at that directory:

```yaml
spec:
  image:
    repository: example.com/superset-with-extensions
    tag: "6.1.0-extensions-v1"
  config: |
    EXTENSIONS_PATH = "/app/extensions"
```

This is the most repeatable path when extension contents should version with the Superset image.

### Mount Extensions With PodTemplate

Mount the extension directory with native Kubernetes volume fields, then point `EXTENSIONS_PATH` at the mount path:

```yaml
spec:
  config: |
    EXTENSIONS_PATH = "/app/extensions"

  podTemplate:
    volumes:
      - name: superset-extensions
        persistentVolumeClaim:
          claimName: superset-extensions
    container:
      volumeMounts:
        - name: superset-extensions
          mountPath: /app/extensions
          readOnly: true
```

Top-level `spec.podTemplate` is inherited by every operator-managed Superset workload Pod, so the extension volume is mounted consistently across the deployment and lifecycle workloads.

Because `.supx` files are binary zip archives, use a storage source suited for binary artifacts.

When you know mounted extension contents have changed, update `spec.forceReload` to roll the component pods:

```yaml
spec:
  forceReload: "extensions-v2"
```

See Superset's
[extension deployment documentation](https://superset.apache.org/developer-docs/extensions/deployment/)
for up-to-date guidance on deploying extensions.

## Bootstrap Script

`bootstrapScript` is an escape hatch for the default Python component and lifecycle task commands. When set, the operator writes it as `superset_bootstrap.sh` in the component or lifecycle ConfigMap and sources it before the default command starts.

```yaml
spec:
  bootstrapScript: |
    pip install my-superset-plugin
```

The top-level value applies to web server, Celery worker, Celery Beat, Celery Flower, MCP server, and lifecycle `migrate`, `rotate`, and `init` task Jobs. The websocket server (Node.js) and seed tasks (which run a database-tool image) do not use this script.

Components and lifecycle tasks can override the top-level script. Set the override to an empty string to disable inheritance:

```yaml
spec:
  bootstrapScript: |
    pip install my-superset-plugin
  celeryWorker:
    bootstrapScript: ""
  lifecycle:
    bootstrapScript: |
      pip install migration-only-helper
```

If you override `podTemplate.container.command` or a lifecycle task `command`, that command is responsible for sourcing `/app/pythonpath/superset_bootstrap.sh` if it still needs the script. `bootstrapScript` is trusted shell code and is stored in the generated ConfigMap, so do not place secrets in it. For production dependency installation, a custom image is usually more repeatable than installing packages on every pod start.

## Feature Flags

`spec.featureFlags` is a typed map of Superset feature flags rendered into `superset_config.py` as `FEATURE_FLAGS = {...}`. Keys conventionally use `UPPER_SNAKE_CASE` (e.g. `ALERT_REPORTS`, `THUMBNAILS`); values are booleans.

```yaml
spec:
  featureFlags:
    ALERT_REPORTS: true
    THUMBNAILS: true
    DASHBOARD_NATIVE_FILTERS: true
```

Keys are emitted in alphabetical order so the rendered config is deterministic and config checksums stay stable across reconciles. Setting `featureFlags: {}` (or omitting the field) leaves `FEATURE_FLAGS` unrendered, falling back to upstream Superset defaults.

For feature flags whose values aren't booleans (rare), use raw `spec.config` instead.

## Celery Configuration

Enable Celery workers for background tasks (caching, scheduled reports, long-running queries) by setting `celeryWorker` and `celeryBeat`. When `spec.valkey` is configured, the operator renders the Celery connectivity fields it can derive from the CRD: broker URL, result backend URL, and optional SSL settings.

```yaml
# With Valkey: connectivity is rendered from the CRD.
spec:
  valkey:
    host: valkey.default.svc
  celeryWorker: {}
  celeryBeat: {}
```

### What the operator renders

When `spec.valkey` is set, the operator renders a `CeleryConfig` class assigned to `CELERY_CONFIG`. This class intentionally contains only managed connectivity:

| Field | Source | Notes |
|---|---|---|
| `broker_url` | `spec.valkey` | f-string from operator-internal Valkey env vars |
| `result_backend` | `spec.valkey` | same |
| `broker_use_ssl` / `redis_backend_use_ssl` | `spec.valkey.ssl` | rendered when SSL is configured |

Application-level Celery behavior is not defaulted by the operator. Define imports, task routes, task annotations, acknowledgement behavior, beat schedules, scheduler expiration, and other Celery app settings explicitly in `spec.config`. This keeps the CRD focused on managed connectivity and avoids freezing Superset application defaults into the Kubernetes API.

Because assigning `CELERY_CONFIG` replaces Superset's own Celery config class, production deployments that enable Celery should include the Celery app settings they rely on. Put settings needed by multiple Python components in top-level `spec.config`; put Beat-only settings such as `beat_schedule` in `spec.celeryBeat.config` so schedule changes roll only the Celery Beat Deployment. The example below is a starting point; review the `superset_config.py` from the Superset version you deploy and tune it for your environment.

```yaml
spec:
  valkey:
    host: valkey.default.svc
  celeryWorker:
    celery:
      prefetchMultiplier: 1
  celeryBeat:
    config: |
      from celery.schedules import crontab

      CELERY_BEAT_SCHEDULER_EXPIRES = 7 * 24 * 60 * 60

      CeleryConfig.beat_schedule = {
          "reports.scheduler": {
              "task": "reports.scheduler",
              "schedule": crontab(minute="*", hour="*"),
              "options": {"expires": CELERY_BEAT_SCHEDULER_EXPIRES},
          },
          "reports.prune_log": {
              "task": "reports.prune_log",
              "schedule": crontab(minute=0, hour=0),
          },
      }
  config: |
    CeleryConfig.imports = (
        "superset.sql_lab",
        "superset.tasks.scheduler",
        "superset.tasks.thumbnails",
        "superset.tasks.cache",
        "superset.tasks.slack",
    )
    CeleryConfig.task_acks_late = False
    CeleryConfig.task_annotations = {
        "sql_lab.get_sql_results": {
            "rate_limit": "100/s",
        },
    }
```

Set worker command-line options such as prefetch multiplier, concurrency, and pool through `spec.celeryWorker.celery` (see [Celery Worker Configuration](#celery-worker-configuration)), not through `CeleryConfig.worker_*` settings. The operator passes them as `celery worker` flags, and those flags take precedence over the matching `CeleryConfig` values.

#### Without Valkey

When `spec.valkey` is unset, the operator emits no `CeleryConfig` class. Provide both connectivity and app behavior manually via `spec.config`:

```yaml
spec:
  config: |
    from celery.schedules import crontab
    class CeleryConfig:
        broker_url = "redis://valkey:6379/0"
        result_backend = "redis://valkey:6379/1"
        imports = ("superset.sql_lab",)
        beat_schedule = {}
    CELERY_CONFIG = CeleryConfig
  celeryWorker: {}
  celeryBeat: {}
```

### Custom Queues And Routes

The operator-rendered `CeleryConfig` is a regular Python class. Extend it from `spec.config` by mutating attributes, subclassing, or replacing `CELERY_CONFIG` outright. For instance-scoped queue naming (preventing cross-instance queue collisions on a shared broker), the operator exposes the parent CR name as `SUPERSET_OPERATOR__INSTANCE_NAME`:

```yaml
spec:
  valkey:
    host: valkey.default.svc
  celeryWorker: {}
  celeryBeat: {}
  config: |
    import os
    from kombu import Queue

    INSTANCE = os.environ["SUPERSET_OPERATOR__INSTANCE_NAME"]

    CeleryConfig.task_queues = (
        Queue(f"{INSTANCE}-prio1", routing_key=f"{INSTANCE}-prio1.tasks", priority=0),
        Queue(f"{INSTANCE}-prio2", routing_key=f"{INSTANCE}-prio2.tasks", priority=1),
        Queue(f"{INSTANCE}-prio3", routing_key=f"{INSTANCE}-prio3.tasks", priority=2),
    )
    CeleryConfig.task_default_queue = f"{INSTANCE}-prio1"
    CeleryConfig.task_routes = {
        "sql_lab*": {"queue": f"{INSTANCE}-prio2", "routing_key": f"{INSTANCE}-prio2.tasks"},
        "cache*":   {"queue": f"{INSTANCE}-prio3", "routing_key": f"{INSTANCE}-prio3.tasks"},
        "reports*": {"queue": f"{INSTANCE}-prio3", "routing_key": f"{INSTANCE}-prio3.tasks"},
    }
```

Use `SUPERSET_OPERATOR__INSTANCE_NAME` whenever you need the parent CR name inside your Python config.

## Gunicorn Configuration

The operator manages Gunicorn worker parameters for the web server by injecting environment variables that Superset's `run-server.sh` reads. By default, even without an explicit `gunicorn` field, the operator injects balanced defaults (2 workers, 8 threads, gthread worker class).

Presets control **workers** and **threads**. All other fields, including `workerClass` (gthread), have static defaults that you can override individually.

| Field | conservative | balanced (default) | performance | aggressive |
|---|---|---|---|---|
| workers | 1 | 2 | 4 | 8 |
| threads | 4 | 8 | 8 | 16 |

Gunicorn runs any worker class as gthread when threads is greater than 1. So when you set `workerClass` to something other than `gthread` and leave `threads` unset, the operator uses 1 thread instead of the preset value.

Set `preset: disabled` to suppress env var injection entirely — Superset's `run-server.sh` built-in defaults will apply instead.

```yaml
spec:
  webServer:
    gunicorn:
      preset: performance      # 4 workers, 8 threads
      timeout: 120             # override static default (60)
      maxRequests: 1000        # enable worker recycling
      maxRequestsJitter: 50
```

The full set of configurable fields (static defaults in parentheses): `timeout` (60), `keepAlive` (2), `maxRequests` (0 = disabled), `maxRequestsJitter` (0), `limitRequestLine` (0 = unlimited), `limitRequestFieldSize` (0 = unlimited).

## Celery Worker Configuration

The operator constructs the celery worker command from structured fields instead of the hardcoded default. Presets control **concurrency**; `pool` defaults to prefork for every preset:

| Field | conservative | balanced (default) | performance | aggressive |
|---|---|---|---|---|
| concurrency | 2 | 4 | 8 | 16 |

Set `preset: disabled` to use the operator's built-in fallback command (`--pool=prefork -O fair -c 4`).

```yaml
spec:
  celeryWorker:
    celery:
      preset: performance        # 8 concurrency, prefork
      maxTasksPerChild: 1000     # recycle workers after 1000 tasks
      softTimeLimit: 3600        # 1h soft limit (raises SoftTimeLimitExceeded)
      timeLimit: 7200            # 2h hard kill
```

Additional fields (static defaults in parentheses): `optimization` (fair), `maxTasksPerChild` (0 = unlimited), `maxMemoryPerChild` (0 = disabled), `prefetchMultiplier` (4), `softTimeLimit` (0 = disabled), `timeLimit` (0 = disabled).

## SQLAlchemy Engine Options

The operator renders `SQLALCHEMY_ENGINE_OPTIONS` in each component's `superset_config.py`, with pool sizing computed from the component's execution model. By default (balanced preset), all components get sensible pool settings without any explicit configuration.

Presets control **poolClass**, **poolSize**, and **maxOverflow**:

| Preset | Pool class | pool\_size | max\_overflow |
|---|---|---|---|
| disabled | *(no rendering)* | — | — |
| conservative | NullPool | — | — |
| balanced (default) | QueuePool | 1 (web/celery/flower), 5 (MCP) | -1 (unlimited) |
| performance | QueuePool | workers (web), concurrency (celery), 1 (flower), 10 (MCP) | -1 |
| aggressive | QueuePool | workers × threads (web), concurrency (celery), 1 (flower), 20 (MCP) | -1 |

CeleryBeat and lifecycle tasks use NullPool under every preset except `disabled` (which renders nothing), since they are singleton or short-lived components with minimal DB interaction. CeleryFlower uses standard pool sizing (defaults to 1 for performance/aggressive since it has no worker configuration).

`spec.sqlaEngineOptions` sets the baseline for all Python components. Per-component `sqlaEngineOptions` on `webServer`, `celeryWorker`, `celeryBeat`, `mcpServer`, or `lifecycle` replaces the top-level entirely (override semantics, not merge).

```yaml
spec:
  sqlaEngineOptions:
    preset: balanced             # applies to all components
    poolRecycle: 1800            # override static default (3600)
  webServer:
    gunicorn:
      preset: performance        # 4 workers, 8 threads
    sqlaEngineOptions:
      preset: performance        # pool_size=4 (gunicorn workers)
  celeryWorker:
    celery:
      concurrency: 12
    sqlaEngineOptions:
      preset: aggressive         # pool_size=12 (celery concurrency)
  celeryBeat: {}                 # always NullPool
```

Static defaults for QueuePool presets (overridable per-field): `poolRecycle` (3600), `poolPrePing` (false), `poolTimeout` (omitted, so SQLAlchemy's default applies). Under NullPool (the `conservative` preset, CeleryBeat, and lifecycle tasks) only `poolclass` is rendered, so the pool fields are ignored.

Individual field overrides take precedence over the preset computation:

```yaml
spec:
  sqlaEngineOptions:
    preset: balanced
    poolSize: 10                 # explicit: overrides preset calculation
    poolPrePing: true            # explicit: overrides static default
```

## Websocket Server

!!! warning "Experimental"
    The websocket server is **experimental and pending security hardening**. It is not yet well supported and may exhibit gaps, either in the operator (e.g. unvalidated path-based gateway/ingress routing) or upstream in the Node.js websocket image. It requires a custom Node.js image (below). Treat its spec and behavior as subject to change, and avoid enabling it in production until it is hardened. See the [security reference](../reference/security.md#what-is-generally-out-of-scope) for details.

Enable Superset's async event streaming by setting `websocketServer`. This deploys a **Node.js** application (not Python) that pushes real-time updates to dashboards via WebSocket connections.

!!! warning "Requires a dedicated image"
    The websocket server is a separate Node.js application and **does not run from the default Superset image**. You must provide an image that contains `websocket_server.js` — the CRD enforces this with a CEL rule that rejects `websocketServer` set without an `image.repository` override. A community-maintained image is available at [`oneacrefund/superset-websocket`](https://hub.docker.com/r/oneacrefund/superset-websocket) (experimental, not officially supported by Apache Superset).

```yaml
spec:
  websocketServer:
    image:
      repository: oneacrefund/superset-websocket
      tag: "latest"
```

Because the websocket server is Node.js-based, it does **not** receive a `superset_config.py`, and `sqlaEngineOptions` is not available on this component. Configuration can be provided with environment variables, inline Development-only `config`, or a Secret-backed `configFrom`.

```yaml
spec:
  websocketServer:
    image:
      repository: oneacrefund/superset-websocket
      tag: "latest"
    podTemplate:
      container:
        env:
          - name: SUPERSET_WEBSERVER_URL
            value: "http://my-superset-web-server:8088"
```

Inline `config` renders `config.json` and mounts it at `/home/superset-websocket/config.json`. It is allowed only in Development mode because websocket config commonly contains `jwtSecret` or Redis credentials:

```yaml
spec:
  environment: Development
  websocketServer:
    image:
      repository: oneacrefund/superset-websocket
      tag: "latest"
    config:
      port: 8080
      logLevel: debug
      jwtSecret: CHANGE-ME
      jwtCookieName: async-token
      redis:
        host: redis.default.svc
        port: 6379
        db: 0
```

In Staging and Production, store `config.json` in a Secret and reference it:

```yaml
spec:
  websocketServer:
    image:
      repository: oneacrefund/superset-websocket
      tag: "latest"
    configFrom:
      name: superset-websocket-config
      key: config.json
```

The operator mounts the Secret key without reading or copying the Secret. If the Secret content changes, update `spec.forceReload` to roll websocket pods.

The websocket server creates a Service (default port 8080) and supports the same scaling, deployment template, and pod template fields as other scalable components.

## MCP Server

Enable the [Model Context Protocol](https://modelcontextprotocol.io/) server by setting `mcpServer`. This deploys a Python-based FastMCP server that exposes Superset's API via MCP, allowing AI assistants and LLM-based tools to interact with Superset:

```yaml
spec:
  mcpServer: {}
```

The MCP server receives a `superset_config.py` with core config (`SECRET_KEY`, structured DB URI if applicable) and top-level/per-component `config` — but not web server port. It runs as a separate Deployment with its own Service (port 8088). The MCP server supports per-component `sqlaEngineOptions` with higher default pool sizes than other components (5 for balanced, 10 for performance, 20 for aggressive) to accommodate concurrent tool invocations.

## Health Probes

```yaml
spec:
  webServer:
    podTemplate:
      container:
        livenessProbe:
          httpGet:
            path: /health
            port: 8088
          initialDelaySeconds: 15
          periodSeconds: 15
        readinessProbe:
          httpGet:
            path: /health
            port: 8088
          initialDelaySeconds: 15
          periodSeconds: 15
```

Components that serve traffic get HTTP or TCP probes on their port by default. The Celery worker serves no traffic, so it gets only a liveness probe that runs `celery inspect ping` against the pod's own worker node (`celery@$HOSTNAME`), checking that the worker still answers over the broker. It starts after 120 seconds and runs every 60 seconds with a 60-second timeout, restarting the container after 3 consecutive failures. Each run imports the Superset app, so size worker memory limits with that headroom. A broker outage fails the probe on every worker, which restarts them after about 3 minutes. Each run also connects to the metastore while the app starts. Connection errors are only logged, but a metastore that does not answer at all, such as during a failover, can hold the probe past its timeout and restart every worker the same way. Setting `livenessProbe` replaces the default, and a custom worker command that changes the node name (`-n`) needs a matching probe. Celery beat has no default probe.

To remove a default probe, set it to an empty object. A Superset resource cannot use `null` to remove a default the way Helm values can, so `{}` is the signal. This works for `livenessProbe`, `readinessProbe`, and `startupProbe` on every component, and follows the usual top-level and per-component override rules:

```yaml
spec:
  celeryWorker:
    podTemplate:
      container:
        livenessProbe: {}
```

## Security Context

Security context can be set at the top level (shared by all components) or overridden per component:

```yaml
spec:
  podTemplate:
    podSecurityContext:
      runAsUser: 1000
      runAsNonRoot: true
      fsGroup: 1000
    container:
      securityContext:
        allowPrivilegeEscalation: false
```

Or override per component (replaces the top-level value):

```yaml
spec:
  webServer:
    podTemplate:
      podSecurityContext:
        runAsUser: 1000
        runAsNonRoot: true
```

If you enable `readOnlyRootFilesystem`, mount an `emptyDir` at `/tmp`. The web server and Celery beat write temporary files there, and fail to start without it:

```yaml
spec:
  podTemplate:
    volumes:
      - name: tmp
        emptyDir: {}
    container:
      securityContext:
        readOnlyRootFilesystem: true
      volumeMounts:
        - name: tmp
          mountPath: /tmp
```

## Autoscaling (HPA)

```yaml
spec:
  webServer:
    autoscaling:
      minReplicas: 2
      maxReplicas: 10
      metrics:
        - type: Resource
          resource:
            name: cpu
            target:
              type: Utilization
              averageUtilization: 75
```

When HPA is configured, the `replicas` field is ignored (HPA manages scaling).

### External scaling

Set `scalingMode: External` to let another controller own the replica count, for example a [KEDA](https://keda.sh) `ScaledObject` that scales Celery workers on broker queue depth. The operator then keeps the Deployment's live replica count, creates no HPA for the component (removing one it created earlier), and ignores the inherited `spec.replicas` and `spec.autoscaling`. A newly created Deployment starts at one replica, and the external controller scales it from there.

Like `replicas` and `autoscaling`, `scalingMode` can be set on a component or once at the top level for every scalable component. A component's own value overrides the top-level one, so `scalingMode: Operator` opts one component out of a top-level `External`. `replicas` and `autoscaling` cannot be set where the effective mode is `External`:

```yaml
spec:
  # Only the Celery workers are scaled externally.
  celeryWorker:
    scalingMode: External
```

```yaml
spec:
  # Every scalable component is scaled externally, except the web server.
  scalingMode: External
  webServer:
    scalingMode: Operator
    replicas: 2
```

A matching KEDA `ScaledObject` targets the component's Deployment by name. Its `TriggerAuthentication` reads the Valkey password from the same Secret key as `valkey.passwordFrom`:

```yaml
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata:
  name: superset-valkey
spec:
  secretTargetRef:
    - parameter: password
      name: superset-valkey  # same Secret and key as valkey.passwordFrom
      key: password
---
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: superset-celery-worker
spec:
  scaleTargetRef:
    name: superset-celery-worker  # <superset name>-celery-worker
  minReplicaCount: 1
  maxReplicaCount: 10
  triggers:
    - type: redis
      metadata:
        address: valkey.example.com:6379  # valkey.host and valkey.port
        databaseIndex: "0"                # valkey.celeryBroker.database
        enableTLS: "true"                 # only when valkey.ssl is set
        listName: celery                  # default Celery queue
        listLength: "4"
      authenticationRef:
        name: superset-valkey
```

KEDA's `minReplicaCount` defaults to 0. Celery workers can scale to zero because new tasks reactivate the queue trigger, but keep it at 1 or more for the web server, websocket server, Flower, and MCP server: incoming requests don't activate a queue trigger, so a component scaled to zero stays unavailable. A queue-length trigger counts only waiting tasks, so scaling in can stop a worker in the middle of a task. Size `celeryWorker.podTemplate.terminationGracePeriodSeconds` for your longest tasks, or slow scale-in with the `ScaledObject`'s `advanced.horizontalPodAutoscalerConfig.behavior`.

#### Switching modes

Let only one controller own the replica count at a time:

- **To `External`:** set `scalingMode: External` first, and create the `ScaledObject` once the operator has removed its HPA. KEDA's admission webhook rejects a `ScaledObject` for a Deployment that another HPA already manages.
- **Back to `Operator`:** delete the `ScaledObject` first, then remove `scalingMode: External` and set `replicas` or `autoscaling` in the same change. While the `ScaledObject` exists, KEDA and the operator would both set the replica count, and without `replicas` or `autoscaling` the Deployment drops to one replica. Deleting the `ScaledObject` leaves the replica count where KEDA last set it, unless `advanced.restoreToOriginalReplicaCount` is set.

A lifecycle drain deletes component Deployments. When they are recreated they start at one replica, and for an externally scaled web server the maintenance page ends as soon as that pod is ready, so traffic briefly reaches a single web-server pod until the external controller scales it up.

## Pod Disruption Budget

```yaml
spec:
  webServer:
    podDisruptionBudget:
      minAvailable: 1
```

## Component Enable/Disable

All components follow the same rule: presence = enabled, absence = disabled. Set a component's spec to enable it (use `{}` for defaults), omit it or set to null to disable:

```yaml
spec:
  webServer:
    replicas: 2          # enabled with 2 replicas
  celeryWorker:
    replicas: 3          # enabled with 3 replicas
  celeryBeat: {}         # enabled with defaults
  celeryFlower: {}       # enabled with defaults
  websocketServer: null  # disabled (or omit entirely)
  mcpServer: {}          # enabled with defaults
```

A Superset CR with no components enabled is valid — the operator will run initialization (if not disabled) but deploy no workloads. The parent status will report `Phase: Running` with condition reason `NoComponentsEnabled`.

### Resource Names

Component resources are named `{parentName}-{componentType}`. For example, a parent named `my-superset` creates resources such as `my-superset-web-server`, `my-superset-celery-worker`, and `my-superset-mcp-server`. ConfigMaps add the `-config` suffix, for example `my-superset-web-server-config`. Lifecycle task Jobs use deterministic names based on `{parentName}-{taskName}`, such as `my-superset-migrate`.

The parent name must be a valid DNS label: lowercase alphanumeric and hyphens only (`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`), at most 63 characters. Since sub-resource names append a component suffix, the parent name is further constrained by the longest enabled component's suffix. The longest suffix is `-websocket-server` (17 characters), so parent names must be at most 46 characters when websocket-server is enabled. Lifecycle tasks are enabled by default, and their ConfigMaps (`{parentName}-migrate-config`) cap parent names at 48 characters unless `lifecycle.disabled` is `true`. CRD validation enforces the appropriate limit for each enabled component and feature.

Additionally, resource names for import jobs are named `{childName}-{kind}-{hash}` for jobs and `{childName}-script-{hash}` for config maps, truncated as well.

## Deployment Template

The `deploymentTemplate` and `podTemplate` fields configure the Kubernetes Deployment and Pod for each component. They mirror the Kubernetes hierarchy as siblings:

```text
deploymentTemplate                  → DeploymentSpec-level
podTemplate                         → PodSpec-level
└── container                       → main container
```

`deploymentTemplate` carries Deployment-level fields: `strategy`, `revisionHistoryLimit`, `minReadySeconds`, `progressDeadlineSeconds`, and `labels`/`annotations` for the Deployment object's own metadata. Deployment `labels`/`annotations` are merged by key (component wins over top-level); operator-managed labels are applied last and cannot be overridden. They land on the Deployment metadata only, so changing them does not roll the pods — for pod metadata use `podTemplate.labels`/`annotations`.

### Three usage patterns

**1. Omit entirely** — use operator defaults (most users start here):

```yaml
spec:
  image:
    tag: "6.1.0"
  webServer:
    replicas: 2
```

**2. Set top-level defaults** — apply to all components:

```yaml
spec:
  deploymentTemplate:
    revisionHistoryLimit: 3
  podTemplate:
    terminationGracePeriodSeconds: 60
    nodeSelector:
      workload: superset
    container:
      resources:
        limits:
          cpu: "2"
          memory: "4Gi"
      env:
        - name: LOG_LEVEL
          value: INFO

  webServer:
    replicas: 2
  celeryWorker:
    replicas: 4
```

All components inherit the deployment template, pod template (node selector, termination grace period), and container template (resources, env vars).

**3. Per-component customization** — field-level merge with top-level:

```yaml
spec:
  deploymentTemplate:
    revisionHistoryLimit: 3
  podTemplate:
    container:
      resources:
        limits:
          cpu: "2"
          memory: "4Gi"
      env:
        - name: LOG_LEVEL
          value: INFO

  webServer:
    replicas: 2
    deploymentTemplate:
      strategy:
        type: RollingUpdate
        rollingUpdate:
          maxSurge: 1
          maxUnavailable: 0
    podTemplate:
      container:
        resources:
          limits:
            cpu: "4"             # replaces entire resources struct
            memory: "8Gi"
        command: ["gunicorn"]
        lifecycle:
          preStop:
            exec:
              command: ["/bin/sh", "-c", "sleep 15"]

  celeryWorker:
    replicas: 8
    podTemplate:
      container:
        env:
          - name: CELERY_CONCURRENCY
            value: "8"           # merged with top-level LOG_LEVEL env var
```

### Merge semantics

Per-component `deploymentTemplate` and `podTemplate` are each **field-level merged** independently with the top-level — you only specify what's different.

| Behavior | Fields |
|----------|--------|
| **Component wins if set** | `resources` (both pod-level and container-level), `affinity`, `securityContext`, `podSecurityContext`, `priorityClassName`, `strategy`, `revisionHistoryLimit`, probes, `lifecycle`, `dnsPolicy`, `dnsConfig`, `runtimeClassName`, `shareProcessNamespace`, `enableServiceLinks`, `terminationGracePeriodSeconds`, `minReadySeconds`, `progressDeadlineSeconds` |
| **Merge by name** | `env`, `volumes`, `volumeMounts`, `sidecars`, `initContainers` |
| **Merge by key** | `annotations`, `labels`, `nodeSelector`, `hostAliases` (by IP) |
| **Append** | `tolerations`, `topologySpreadConstraints`, `envFrom` |
| **No inheritance** | `command`, `args` (component-only, not inherited from top-level) |

**Note on append fields:** `tolerations`, `topologySpreadConstraints`, and `envFrom` are concatenated (top-level first, then component-level) without deduplication. To avoid duplicates in the final pod spec, define each entry at one level only — typically top-level for shared entries and component-level for component-specific ones.

### Available fields

**Deployment level** (`deploymentTemplate.*`):

| Field | Description |
|---|---|
| `revisionHistoryLimit` | Old ReplicaSets to retain for rollback |
| `minReadySeconds` | Seconds before a pod is considered available |
| `progressDeadlineSeconds` | Seconds before a rollout is considered failed |
| `strategy` | Update strategy (RollingUpdate or Recreate) |
| `labels` | Deployment object labels (merged by key; operator labels cannot be overridden) |
| `annotations` | Deployment object annotations (merged by key) |

**Pod level** (`podTemplate.*`):

| Field | Description |
|---|---|
| `annotations` | Pod annotations (merged with operator-managed annotations) |
| `labels` | Pod labels (merged; operator labels cannot be overridden) |
| `affinity` | Pod/node affinity and anti-affinity |
| `tolerations` | Node tolerations (appended) |
| `nodeSelector` | Node label selector (merged by key) |
| `topologySpreadConstraints` | Topology spread constraints (appended) |
| `hostAliases` | /etc/hosts entries (merged by IP) |
| `podSecurityContext` | Pod-level security context |
| `priorityClassName` | Pod priority class |
| `volumes` | Volumes (merged by name with operator-injected volumes) |
| `sidecars` | Sidecar containers (merged by name) |
| `initContainers` | Init containers (merged by name) |
| `terminationGracePeriodSeconds` | Grace period for pod shutdown |
| `dnsPolicy` | DNS resolution policy |
| `dnsConfig` | Custom DNS configuration |
| `runtimeClassName` | RuntimeClass (e.g., gVisor, Kata) |
| `shareProcessNamespace` | Share PID namespace between containers |
| `enableServiceLinks` | Inject service environment variables |
| `resources` | Pod-level resource requirements (Kubernetes 1.34+, requires PodLevelResources feature gate) |

**Container level** (`podTemplate.container.*`):

| Field | Description |
|---|---|
| `resources` | CPU/memory requests and limits |
| `env` | Environment variables (merged by name) |
| `envFrom` | ConfigMap/Secret env sources (appended) |
| `volumeMounts` | Volume mounts (merged by name) |
| `securityContext` | Container-level security context |
| `command` | Container entrypoint (no inheritance) |
| `args` | Container arguments (no inheritance) |
| `livenessProbe` | Liveness probe |
| `readinessProbe` | Readiness probe |
| `startupProbe` | Startup probe |
| `lifecycle` | preStop/postStart lifecycle hooks |

Container ports are not configurable. Each component listens on a fixed port set by the operator, and its Service, default probes, and NetworkPolicy target that port. To change the port clients connect to, set `service.port` (see [Services](networking-and-monitoring.md#services)).

**Pod-level resources** (Kubernetes 1.34+): When `podTemplate.resources` is set, it defines the total resource budget for the entire pod, enabling resource sharing among containers (main + sidecars). Container-level `podTemplate.container.resources` remains available for per-container limits.

```yaml
spec:
  podTemplate:
    resources:
      requests:
        cpu: "4"
        memory: "8Gi"
      limits:
        cpu: "8"
        memory: "16Gi"
    container:
      resources:
        requests:
          cpu: "2"
          memory: "4Gi"
```

## Force Reload

Trigger a rolling restart of all components:

```yaml
spec:
  forceReload: "2026-03-14T12:00:00Z"
```

Change the value to any new string to trigger a restart. This is primarily useful for **secret rotation**: when you update a Kubernetes Secret's data, pods don't automatically restart because the operator references secrets via `valueFrom.secretKeyRef` (resolved at pod creation time). Changing `forceReload` forces new pods that pick up the updated secret values.

Use the same mechanism when you know mounted extension contents have changed.

## Suspend Reconciliation

Temporarily pause reconciliation without deleting resources:

```yaml
spec:
  suspend: true
```

When suspended, the operator stops all reconciliation — no lifecycle task Jobs run, no component resources are created or updated, and no resources are deleted. Set `suspend: false` (or remove the field) to resume.

## Importing databases and datasets

Use `SupersetDatabase` and `SupersetDataset` resources to register database connections and datasets through Superset's asset import API. Each resource references a same-namespace `Superset` resource; datasets also reference a same-namespace `SupersetDatabase`. The Superset web server must be configured and available and the parent `SupersetDatabase` for `SupersetDataset`. API credentials must belong to an account allowed to import database and dataset assets.

The API login and database credentials are Secret references. `SupersetDatabase` accepts either structured `connection` fields or `uriFrom` for a complete SQLAlchemy URI. Set `engine` explicitly with `uriFrom`. Plaintext passwords and URIs are not accepted. Dataset `tableName` is required; set `sql` as well when importing a virtual dataset.

`SupersetDataset` is a specific child CR that inherits elements of `SupersetDatabase`. Specifically, `SupersetDataset` is the CR representing a specific query within a larger database. As such, `SupersetDataset` possesses the elements of `SupersetDatabase` as an attribute with greater specification of the query within said `SupersetDatabase`.

Changing Secret data behind an unchanged selector does not trigger an import. After rotating a database credential, change `spec.trigger` to a new opaque value to re-import the database with the updated Secret contents. The trigger is included in the database import checksum; Secret values remain unread by the operator.

```yaml
apiVersion: superset.apache.org/v1alpha1
kind: SupersetDatabase
metadata:
  name: analytics-db
spec:
  supersetRef:
    name: analytics
  name: Analytics database
  engine: postgresql
  connection:
    host: postgres.example.svc
    database: warehouse
    username: superset_reader
    passwordFrom:
      name: warehouse-credentials
      key: password
  apiAuth:
    usernameFrom:
      name: superset-importer
      key: username
    passwordFrom:
      name: superset-importer
      key: password
  # Injects Secret values into the database's encrypted_extra JSON document.
  # Requires Superset 6.1.0 or later.
  encryptedExtraFrom:
    - jsonPath: $.parameters
      valueFrom:
        name: warehouse-credentials
        key: parameters
  # Secret key holding the serialized SSH tunnel configuration JSON
  # (server address and optional port/username); the refs below supply
  # the tunnel's password, private key, and private key password.
  sshTunnelFrom:
    name: warehouse-tunnel
    key: tunnel
  sshTunnelPasswordFrom:
    name: warehouse-tunnel
    key: password
  sshTunnelPrivateKeyFrom:
    name: warehouse-tunnel
    key: private-key
  sshTunnelPrivateKeyPasswordFrom:
    name: warehouse-tunnel
    key: private-key-password
  allowDml: true        # permit write statements from SQL Lab
  fileUpload: false     # permit file uploads to this database
  exposeInSqlLab: true  # make the database selectable in SQL Lab
  impersonateUser: false # enable user impersonation where supported
  deletionPolicy: Retain # only Retain is supported: the Superset-side asset survives CR deletion
---
apiVersion: superset.apache.org/v1alpha1
kind: SupersetDataset
metadata:
  name: orders
spec:
  supersetRef:
    name: analytics
  databaseRef:
    name: analytics-db
  tableName: orders
  schema: public         # (NOTE: if unset, then the field is treated as a wildcard (matches anything) behavior mirrors Superset)
  catalog: main          # table catalog, when supported by the database (NOTE: if unset, then the field is treated as a wildcard (matches anything) behavior mirrors Superset)
  extra: '{"certification": {"details": "verified"}}' # Superset dataset metadata/options as a JSON string or any other format (dependent on your use case)
  deletionPolicy: Retain # only Retain is supported: the Superset-side asset survives CR deletion
  apiAuth:
    usernameFrom:
      name: superset-importer
      key: username
    passwordFrom:
      name: superset-importer
      key: password
```

The operator generates stable asset UUIDs and records them in resource status. It creates an import Job for each resource; failed attempts are bounded to a default maximum of 3 attempts. Failures the import runner classifies as a client-side configuration error (a Superset REST API 4xx response other than 408/429) or an identity collision (an existing Superset asset already claims the import identity) are not retried: they surface as `UnableToAccess` or `IdentityCollision` conditions, and updating the spec — which changes the import checksum — requests a retry. After other retries are exhausted, fix the cause and reset `status.retryCount` to `0` to request a manual retry (for example, `kubectl patch supersetdatabase analytics-db --subresource=status --type=merge -p '{"status":{"retryCount":0}}'`). Deleting either Kubernetes resource retains its asset in Superset as specified in the `deletionPolicy` field. For GitOps deployments, commit these resources alongside the `Superset` resource and let a tool such as Argo CD synchronize changes. See [Secret handling](../reference/security.md#secret-handling) for the Action Log configuration required to avoid recording import request data in Superset.

`deletionPolicy` is a field that currently sets a 'Retain-only' policy. This field introduces opportunity for future expansion for systems such as ArgoCD. However, within the scope of the writing of this documentation, this field is restricted to only 'Retain-only'.

Re-import jobs will see the updating of existing synced tables as `overwrite` is disabled. The updating of table is done through Superset's RestAPI to avoid breaking synced tabled. Empty columns within datasets are refreshed automatically until some data is presented. However, changes to `SupersetDatabase` will trigger a dataset cascade of reimports for the child CRs of the respective `SupersetDatabase`. These reimports are triggered when either the checksum is changed or secrets are rotated; which are triggered as Operator cannot see the secrets themselves.

### SupersetDatabase and SupersetDataset Status Fields

| Attribute | Description |
|---|---|
| `uuid` | Unique user identification that is deterministically generated |
| `observedGeneration` | When the last import occured |
| `checksum` | Value based on the sum of Spec, UUID, parent name and runner script, can trigger reimports if changed |
| `jobName` | name of the import job |
| `jobUID` | ID of the import job |
| `retryCount` | number of retries |
| `conditions` | Describe the state of the job |

## Connecting PostgreSQL and Valkey

The operator does not manage database or cache infrastructure. Use one of these approaches:

### Managed Services

Set connection details via `secretKeyFrom`, `metastore.uriFrom`, and `valkey`:

```yaml
spec:
  secretKeyFrom:
    name: superset-secrets
    key: secret-key
  metastore:
    uriFrom:
      name: superset-db
      key: uri
  valkey:
    host: valkey.default.svc
    passwordFrom:
      name: valkey-credentials
      key: password
```

### CloudNativePG

Use [CloudNativePG](https://cloudnative-pg.io/) for PostgreSQL:

```yaml
# CloudNativePG Cluster (separate CR)
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: superset-pg
spec:
  instances: 3
  storage:
    size: 10Gi
```

Then reference the connection secret via `metastore.uriFrom` on your Superset CR.

### Redis Operator

Use the [Redis Operator](https://github.com/spotahome/redis-operator) or [Bitnami Redis Helm chart](https://github.com/bitnami/charts/tree/main/bitnami/redis) for Redis or Valkey, and configure the connection via `valkey`.
