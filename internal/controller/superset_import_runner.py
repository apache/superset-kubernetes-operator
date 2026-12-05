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

"""Standard-library-only Superset asset import runner."""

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


class ImportFailure(Exception):
    def __init__(self, category, status="unknown"):
        self.category = category
        self.status = status


def http_request(session, url, data=None, headers=None, method=None):
    request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with session.open(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        raise ImportFailure("http_error", exc.code) from None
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

    if kind == "database":
        asset_path = "databases/" + asset_uuid + ".yaml"
        uri = os.environ.get("DATABASE_URI", "")
        if uri:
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
    _, body = http_request(opener, endpoint + "/api/v1/security/login", login, {"Content-Type": "application/json"})
    token = json.loads(body)["access_token"]
    headers = {"Authorization": "Bearer " + token}
    _, body = http_request(opener, endpoint + "/api/v1/security/csrf_token/", headers=headers)
    csrf = json.loads(body)["result"]
    fields = {
        "overwrite": "true",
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
    boundary, body = multipart(fields, bundle_io.getvalue())
    headers.update({"Content-Type": "multipart/form-data; boundary=" + boundary,
                    "X-CSRFToken": csrf, "Referer": endpoint + "/"})
    http_request(opener, endpoint + "/api/v1/assets/import/", body, headers, "POST")
    print(kind + " imported: " + asset_uuid)


if __name__ == "__main__":
    try:
        run()
    except ImportFailure as failure:
        print("import failed: HTTP " + str(failure.status) + " (" + failure.category + ")", file=sys.stderr)
        sys.exit(1)
    except Exception:
        print("import failed: HTTP unknown (configuration_or_protocol_error)", file=sys.stderr)
        sys.exit(1)
