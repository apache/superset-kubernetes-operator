#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Standard-library-only Superset asset import runner.

Imports run as a non-destructive PUT-first upsert: an asset that already
exists in Superset is updated through its regular REST API (which never
touches dataset columns/metrics), and only missing assets fall back to the
import endpoint, posted with ``overwrite=false``.
"""

import http.cookiejar
import io
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile

# Password placeholder written into the imported sqlalchemy_uri (matches
# superset.constants.PASSWORD_MASK). Superset stores the real credential
# separately and injects it at connection time.
PASSWORD_MASK = "X" * 10

# On failure the runner writes a small JSON record here; Kubernetes copies
# this file into the pod's termination message, which is how the operator
# learns why the Job failed.
TERMINATION_LOG_PATH = "/dev/termination-log"


class ImportFailure(Exception):
    def __init__(self, category, status="unknown"):
        self.category = category
        self.status = status


def classify_failure(failure):
    """Map a failure onto the coarse category the operator branches on.

    A 4xx response is a client-side configuration problem (bad endpoint, bad
    credentials, invalid payload) that no retry can fix, so it is reported as
    "config_error"; 408 (request timeout) and 429 (throttled) are the
    transient exceptions and stay "http_error". Every other failure keeps its
    own category unchanged.
    """
    if (failure.category == "http_error"
            and isinstance(failure.status, int)
            and 400 <= failure.status <= 499
            and failure.status not in (408, 429)):
        return "config_error"
    return failure.category


def write_termination_message(payload):
    """Best-effort JSON dump of ``payload`` to the termination log.

    Kubernetes copies this file into the pod's termination message, which is
    how the operator learns why the Job failed; failing to write it is
    non-fatal (the stderr line remains the only trace).
    """
    try:
        with open(TERMINATION_LOG_PATH, "w") as log:
            log.write(json.dumps(payload))
    except OSError:
        pass


def http_request(session, url, data=None, headers=None, method=None):
    """Perform an HTTP request and return ``(status, body)``.

    HTTP-level failures are reported through the returned status code so
    callers can branch on it; only failures below the HTTP layer (DNS,
    refused connections, timeouts) raise ImportFailure("connection_error").
    """
    request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with session.open(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()
    except Exception:
        raise ImportFailure("connection_error") from None


def multipart(fields, bundle):
    boundary = "----superset-" + uuid.uuid4().hex
    body = io.BytesIO()
    for name, value in fields.items():
        body.write(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\n\r\n" + value + "\r\n").encode())
    body.write(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"bundle\"; filename=\"import.zip\"\r\nContent-Type: application/zip\r\n\r\n").encode())
    body.write(bundle)
    body.write(("\r\n--" + boundary + "--\r\n").encode())
    return boundary, body.getvalue()


def get_json(session, url, headers):
    """GET a JSON API resource; returns ``(status, parsed-body-or-None)``."""
    status, body = http_request(session, url, headers=headers)
    try:
        return status, json.loads(body)
    except ValueError:
        return status, None


def find_database_by_uuid(session, endpoint, headers, database_uuid):
    """Return the numeric id of the database with ``database_uuid``, or None.

    DatabaseRestApi has no uuid item-GET, so the uuid is resolved through the
    list endpoint using the RISON filter the Superset UI itself sends:
    ?q=(filters:!((col:uuid,opr:eq,value:'<uuid>'))). The list response rows
    carry both ``id`` and ``uuid``.
    """
    query = urllib.parse.quote("(filters:!((col:uuid,opr:eq,value:'" + database_uuid + "')))")
    status, payload = get_json(session, endpoint + "/api/v1/database/?q=" + query, headers)
    if status != 200:
        raise ImportFailure("http_error", status)
    rows = (payload or {}).get("result") or []
    if not rows:
        return None
    return rows[0]["id"]


def maybe_refresh_dataset(session, endpoint, headers, asset_uuid):
    """Refresh a dataset whose GET response shows an empty columns array.

    A freshly sparse-imported dataset -- and one restored from soft delete by
    the import, which arms the children sync and wipes columns -- starts
    without TableColumn rows; the refresh repopulates columns and metrics
    from the source database. Best effort by design: any non-200 refresh
    outcome is a non-fatal warning and never fails the import.
    """
    status, payload = get_json(session, endpoint + "/api/v1/dataset/" + asset_uuid, headers)
    if status != 200:
        # Only the update path reaches this probe: on the create path a
        # collision is already detected before calling here, so a 404 means
        # the dataset vanished between the PUT and this probe -- anomalous,
        # but the refresh stays best-effort and the import still succeeds.
        return
    payload = payload or {}
    dataset_id = payload.get("id")
    result = payload.get("result") or {}
    if dataset_id is None or result.get("columns") != []:
        return
    refresh_status, _ = http_request(
        session,
        endpoint + "/api/v1/dataset/" + str(dataset_id) + "/refresh",
        headers=headers,
        method="PUT",
    )
    if refresh_status != 200:
        print("dataset refresh warning: HTTP " + str(refresh_status), file=sys.stderr)


def import_bundle(session, endpoint, headers, fields, bundle):
    """POST a zipped asset bundle to the import endpoint; returns the status."""
    boundary, body = multipart(fields, bundle)
    post_headers = dict(headers)
    post_headers["Content-Type"] = "multipart/form-data; boundary=" + boundary
    status, _ = http_request(session, endpoint + "/api/v1/assets/import/", body, post_headers, "POST")
    return status


def run_dataset(session, endpoint, headers, settings, asset_uuid, fields, bundle):
    # The dataset always targets a database that must already exist: the
    # sparse import bundle resolves database_uuid against it, and the PUT
    # body pins it via database_id.
    database_id = find_database_by_uuid(session, endpoint, headers, settings["database_uuid"])
    if database_id is None:
        print("target database not found: " + settings["database_uuid"], file=sys.stderr)
        raise ValueError("target database not found: " + settings["database_uuid"])

    status, payload = get_json(session, endpoint + "/api/v1/dataset/" + asset_uuid, headers)
    if status == 200:
        # Update path: PUT only rewrites the submitted fields (plain setattr
        # loop), so existing columns/metrics -- and the charts bound to them --
        # are left untouched. UpdateDatasetCommand honors database_id: it pops
        # the key, resolves the Database model, and setattr()s it back onto
        # the dataset (superset/commands/dataset/update.py), so sending it
        # also performs a rebind when the target database differs.
        dataset_id = (payload or {}).get("id")
        result = (payload or {}).get("result") or {}
        if dataset_id is None:
            raise ValueError("dataset response is missing an id")
        body = {"table_name": settings["table_name"], "database_id": database_id}
        for key in ("sql", "schema", "catalog", "extra"):
            if key in settings:
                body[key] = settings[key]
        # always_filter_main_dttm has load_default=False in DatasetPutSchema:
        # omitting it would force False onto the dataset, so echo the stored
        # value back whenever the GET response exposes it.
        if "always_filter_main_dttm" in result:
            body["always_filter_main_dttm"] = result["always_filter_main_dttm"]
        put_headers = dict(headers)
        put_headers["Content-Type"] = "application/json"
        put_status, _ = http_request(
            session,
            endpoint + "/api/v1/dataset/" + str(dataset_id),
            json.dumps(body).encode(),
            put_headers,
            "PUT",
        )
        if put_status != 200:
            raise ImportFailure("http_error", put_status)
        # A dataset left with zero columns (e.g. wrecked by a destructive
        # import) is healed by the refresh; populated datasets skip it.
        maybe_refresh_dataset(session, endpoint, headers, asset_uuid)
        print("dataset updated: " + asset_uuid)
        return
    if status != 404:
        raise ImportFailure("http_error", status)

    # Create path: the bundle's UUID was just verified to be absent, so
    # overwrite=false cannot clobber an existing asset. The import endpoint
    # answers with an unconditional {"message": "OK"}, so a 200 means the
    # dataset was created OR that an identity match (same database, catalog,
    # schema and table_name, different UUID) was silently returned unchanged;
    # the re-probe below distinguishes the two.
    post_status = import_bundle(session, endpoint, headers, fields, bundle)
    if post_status != 200:
        raise ImportFailure("http_error", post_status)
    # Collision check: find_existing_by_import_identity matches on (database,
    # catalog, schema, table_name) and, with overwrite=false, returns the
    # existing dataset unchanged -- a 404 on our own UUID therefore proves
    # the import no-opped onto that foreign dataset and our UUID was never
    # created.
    status, payload = get_json(session, endpoint + "/api/v1/dataset/" + asset_uuid, headers)
    if status == 404:
        raise ImportFailure("identity_collision", 404)
    if status != 200:
        raise ImportFailure("http_error", status)
    # A fresh sparse import creates the dataset with zero columns and the
    # refresh repopulates them.
    maybe_refresh_dataset(session, endpoint, headers, asset_uuid)
    print("dataset imported: " + asset_uuid)


def run_database(session, endpoint, headers, settings, asset_uuid, fields, bundle, real_uri, encrypted_extra_secrets):
    database_id = find_database_by_uuid(session, endpoint, headers, asset_uuid)
    if database_id is not None:
        # Update path: PUT the fields this CR manages with their real values.
        # Omitted keys preserve what the UI (or a previous import) stored --
        # most importantly ``extra``, whose UI-edited content is preserved by
        # not sending it at all.
        uri = real_uri
        if not uri:
            engine = settings.get("engine", "")
            host = os.environ.get("DB_HOST", settings.get("host", ""))
            port = os.environ.get("DB_PORT", settings.get("port", ""))
            database = os.environ.get("DB_NAME", settings.get("database", ""))
            user = os.environ.get("DB_USERNAME", settings.get("username", ""))
            real_password = os.environ.get("DB_PASSWORD", "")
            authority = urllib.parse.quote(user, safe="")
            if real_password:
                # The password must ride in the URI (percent-encoded) so
                # set_sqlalchemy_uri stores it; a URI without a password
                # component would silently wipe the stored credential.
                authority += ":" + urllib.parse.quote(real_password, safe="")
            if authority:
                authority += "@"
            authority += host + ((":" + port) if port else "")
            uri = engine + "://" + authority + (("/" + urllib.parse.quote(database, safe="")) if database else "")
        body = {"database_name": settings["name"], "sqlalchemy_uri": uri}
        for key in ("allow_dml", "allow_file_upload", "expose_in_sqllab", "impersonate_user"):
            if key in settings:
                body[key] = settings[key] == "true"
        if encrypted_extra_secrets:
            # Real values pass through the mask-unmask merge untouched, so
            # they are sent verbatim (masked_encrypted_extra is a JSON
            # string); omitted entirely when there are none.
            body["masked_encrypted_extra"] = json.dumps(encrypted_extra_secrets)
        ssh_tunnel = os.environ.get("SSH_TUNNEL")
        if ssh_tunnel:
            tunnel = json.loads(ssh_tunnel)
            for env, key in (("SSH_TUNNEL_PASSWORD", "password"),
                             ("SSH_TUNNEL_PRIVATE_KEY", "private_key"),
                             ("SSH_TUNNEL_PRIVATE_KEY_PASSWORD", "private_key_password")):
                value = os.environ.get(env)
                if value:
                    tunnel[key] = value
            body["ssh_tunnel"] = tunnel
        put_headers = dict(headers)
        put_headers["Content-Type"] = "application/json"
        put_status, _ = http_request(
            session,
            endpoint + "/api/v1/database/" + str(database_id),
            json.dumps(body).encode(),
            put_headers,
            "PUT",
        )
        if put_status != 200:
            raise ImportFailure("http_error", put_status)
        print("database updated: " + asset_uuid)
        return

    # Create path: the bundle's UUID was just verified to be absent, so
    # overwrite=false cannot clobber an existing database.
    post_status = import_bundle(session, endpoint, headers, fields, bundle)
    if post_status != 200:
        raise ImportFailure("http_error", post_status)
    # Collision check: the import endpoints answer with an unconditional
    # {"message": "OK"}, and Superset's importer matches an existing database
    # by database_name (verified in
    # superset/commands/database/importers/v1/utils.py and
    # Database.import_from_dict), silently UPDATING that foreign database in
    # place with a fresh UUID instead of creating ours. An empty re-resolve
    # therefore proves a same-name database claimed the import; there is no
    # observed 404 to report, so the status stays "unknown".
    database_id = find_database_by_uuid(session, endpoint, headers, asset_uuid)
    if database_id is None:
        raise ImportFailure("identity_collision")
    print("database imported: " + asset_uuid)


def run():
    settings = json.loads(os.environ["SUPERSET_IMPORT_SETTINGS"])
    username = os.environ["SUPERSET_USERNAME"]
    password = os.environ["SUPERSET_PASSWORD"]
    endpoint = settings.pop("endpoint").rstrip("/")
    kind = settings.pop("kind")
    asset_uuid = settings["uuid"]
    settings.pop("uuid")
    asset = {"version": "1.0.0", "uuid": asset_uuid}
    passwords = {}
    ssh_passwords, ssh_keys, ssh_key_passwords, encrypted_extra_secrets = {}, {}, {}, {}
    real_uri = ""

    if kind == "database":
        asset_path = "databases/" + asset_uuid + ".yaml"
        uri = os.environ.get("DATABASE_URI", "")
        if uri:
            real_uri = uri  # sent verbatim on the PUT update path
            parsed = urllib.parse.urlsplit(uri)
            real_password = urllib.parse.unquote(parsed.password or "")
            host = parsed.hostname or ""
            if parsed.port:
                host += ":" + str(parsed.port)
            safe_netloc = host
            if parsed.username:
                credentials = urllib.parse.quote(urllib.parse.unquote(parsed.username), safe="")
                if real_password:
                    credentials += ":" + PASSWORD_MASK  # The actual credential is sent separately.
                safe_netloc = credentials + "@" + host
            safe_uri = urllib.parse.urlunsplit((parsed.scheme, safe_netloc, parsed.path, parsed.query, parsed.fragment))
        else:
            engine = settings.get("engine", "")
            host = os.environ.get("DB_HOST", settings.get("host", ""))
            port = os.environ.get("DB_PORT", settings.get("port", ""))
            database = os.environ.get("DB_NAME", settings.get("database", ""))
            user = os.environ.get("DB_USERNAME", settings.get("username", ""))
            real_password = os.environ.get("DB_PASSWORD", "")
            authority = urllib.parse.quote(user, safe="")
            if real_password:
                authority += ":" + PASSWORD_MASK  # The actual credential is sent separately.
            if authority:
                authority += "@"
            authority += host + ((":" + port) if port else "")
            safe_uri = engine + "://" + authority + (("/" + urllib.parse.quote(database, safe="")) if database else "")
        asset.update({"database_name": settings["name"], "sqlalchemy_uri": safe_uri})
        # Superset's import_database() reads config["extra"] unconditionally.
        asset["extra"] = {}
        ssh_tunnel = os.environ.get("SSH_TUNNEL")
        if ssh_tunnel:
            asset["ssh_tunnel"] = json.loads(ssh_tunnel)
        for key in ("allow_dml", "allow_file_upload", "expose_in_sqllab", "impersonate_user"):
            if key in settings:
                asset[key] = settings[key] == "true"
        if real_password:
            passwords[asset_path] = real_password
        for env, target in (("SSH_TUNNEL_PASSWORD", ssh_passwords),
                            ("SSH_TUNNEL_PRIVATE_KEY", ssh_keys),
                            ("SSH_TUNNEL_PRIVATE_KEY_PASSWORD", ssh_key_passwords)):
            value = os.environ.get(env)
            if value:
                target[asset_path] = value
        extra = {}
        for key, value in os.environ.items():
            if key.startswith("ENCRYPTED_EXTRA_") and key.rsplit("_", 1)[-1].isdigit():
                index = key.rsplit("_", 1)[-1]
                path = settings.get("encrypted_extra_path_" + index, "$")
                extra[path] = "**********"
                encrypted_extra_secrets[path] = value
        if extra:
            asset["masked_encrypted_extra"] = json.dumps(extra)
    elif kind == "dataset":
        asset_path = "datasets/" + asset_uuid + ".yaml"
        asset.update({"table_name": settings["table_name"], "database_uuid": settings["database_uuid"]})
        for key in ("sql", "schema", "catalog", "extra"):
            if key in settings:
                asset[key] = settings[key]
    else:
        raise ImportFailure("invalid_asset_kind")

    bundle_io = io.BytesIO()
    with zipfile.ZipFile(bundle_io, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("import/metadata.yaml", json.dumps({"version": "1.0.0", "type": "assets"}))
        archive.writestr("import/" + asset_path, json.dumps(asset))

    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    login = json.dumps({"username": username, "password": password, "provider": "db", "refresh": True}).encode()
    login_status, body = http_request(opener, endpoint + "/api/v1/security/login", login, {"Content-Type": "application/json"})
    if login_status != 200:
        raise ImportFailure("http_error", login_status)
    token = json.loads(body)["access_token"]
    headers = {"Authorization": "Bearer " + token}
    csrf_status, body = http_request(opener, endpoint + "/api/v1/security/csrf_token/", headers=headers)
    if csrf_status != 200:
        raise ImportFailure("http_error", csrf_status)
    csrf = json.loads(body)["result"]
    headers.update({"X-CSRFToken": csrf, "Referer": endpoint + "/"})
    fields = {
        "overwrite": "false",
        "passwords": json.dumps(passwords),
        "ssh_tunnel_passwords": json.dumps(ssh_passwords),
        "ssh_tunnel_private_keys": json.dumps(ssh_keys),
        "ssh_tunnel_private_key_passwords": json.dumps(ssh_key_passwords),
        "encrypted_extra_secrets": json.dumps({asset_path: encrypted_extra_secrets}),
    }
    if kind == "dataset":
        # Sparse mode resolves database_uuid against databases that already
        # exist in Superset instead of only those in this bundle.
        fields["sparse"] = "true"
        run_dataset(opener, endpoint, headers, settings, asset_uuid, fields, bundle_io.getvalue())
    else:
        run_database(opener, endpoint, headers, settings, asset_uuid, fields,
                     bundle_io.getvalue(), real_uri, encrypted_extra_secrets)


if __name__ == "__main__":
    try:
        run()
    except ImportFailure as failure:
        # The exit code stays a plain 1 for every failure; the termination
        # message below is the structured channel the operator reads.
        category = classify_failure(failure)
        write_termination_message({"category": category, "status": failure.status})
        print("import failed: HTTP " + str(failure.status) + " (" + category + ")", file=sys.stderr)
        sys.exit(1)
    except Exception:
        write_termination_message({"category": "configuration_or_protocol_error", "status": "unknown"})
        print("import failed: HTTP unknown (configuration_or_protocol_error)", file=sys.stderr)
        sys.exit(1)
