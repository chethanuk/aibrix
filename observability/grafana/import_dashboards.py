#!/usr/bin/env python3
# Copyright 2026 The Aibrix Team.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Install every dashboard in this directory into one Grafana folder.

Environment: GRAFANA_URL, plus GRAFANA_TOKEN or GRAFANA_USER and
GRAFANA_PASSWORD. Credentials are never taken from the command line.
"""

import argparse
import base64
import http.client
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


class NoRedirect(urllib.request.HTTPRedirectHandler):
    # urllib would resend the Authorization header to the redirect target.
    def redirect_request(self, *args):
        return None


OPENER = urllib.request.build_opener(NoRedirect)


def connect():
    """Return (base URL, Authorization header value) from the environment."""
    url = os.environ.get("GRAFANA_URL", "").rstrip("/")
    # Checked on the whole URL and before parsing: a "/" or "#" in a password
    # moves the "@" out of the host part, and parse errors quote the URL.
    if "@" in url:
        sys.exit("error: GRAFANA_URL must not contain credentials")
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        sys.exit("error: set GRAFANA_URL, for example http://localhost:3000")

    token = os.environ.get("GRAFANA_TOKEN", "").strip()
    if token:
        # http.client would print a malformed header, and the token with it.
        if not (token.isascii() and token.isprintable()) or " " in token:
            sys.exit("error: GRAFANA_TOKEN contains characters a token cannot have")
        return url, "Bearer " + token
    user = os.environ.get("GRAFANA_USER", "")
    password = os.environ.get("GRAFANA_PASSWORD", "")
    if user and password:
        return url, "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
    sys.exit("error: set GRAFANA_TOKEN, or GRAFANA_USER and GRAFANA_PASSWORD")


def call(grafana, path, body=None, missing=None, what=None, stale=False):
    """GET path, or POST body to it.

    A 404 or 403 exits with the `missing` message; other errors name `what` or path.
    With `stale`, a save refused only for its version returns None.
    """
    url, authorization = grafana
    request = urllib.request.Request(
        url + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": authorization, "Content-Type": "application/json"},
    )
    try:
        with OPENER.open(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 401:
            sys.exit(f"error: {what or path}: Grafana rejected the credentials (HTTP 401)")
        if error.code == 404 and missing:
            sys.exit("error: " + missing)
        # Grafana hides a missing folder from a non-admin behind a 403.
        if error.code == 403 and missing:
            sys.exit(f"error: {missing}, or no permission to read it (HTTP 403)")
        # A proxy may echo the request headers in its error page.
        try:
            raw = error.read(65536)
        except (OSError, http.client.HTTPException):
            raw = b""
        if stale and error.code == 412 and b"version-mismatch" in raw:
            return None
        detail = raw.decode(errors="replace").replace(authorization.split()[1], "***")[:500]
        sys.exit(f"error: {what or path}: Grafana answered HTTP {error.code} {detail}")
    except (OSError, ValueError, http.client.HTTPException) as error:
        sys.exit(f"error: {what or path}: no usable answer from {url}: {error}")


def prepare(path, datasource):
    """Return the dashboard in `path`, bound to the chosen data source."""
    text = path.read_text(encoding="utf-8")
    dashboard = json.loads(text)
    if not isinstance(dashboard.get("uid"), str) or not dashboard["uid"]:
        # Without a fixed uid every run would create another copy.
        sys.exit(f"error: {path.name}: dashboard has no uid")
    for item in dashboard.get("__inputs", []):
        if item.get("type") != "datasource" or item.get("pluginId") != "prometheus":
            sys.exit(f"error: {path.name}: unsupported input {item.get('name')}")
        text = text.replace("${%s}" % item["name"], json.dumps(datasource["uid"])[1:-1])

    dashboard = json.loads(text)
    for key in ("id", "__inputs", "__requires"):
        dashboard.pop(key, None)
    for variable in dashboard.get("templating", {}).get("list", []):
        if variable.get("type") == "datasource" and variable.get("query") == "prometheus":
            variable["current"] = {"selected": True, "text": datasource["name"], "value": datasource["uid"]}
    return dashboard


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--folder", required=True, help="UID of an existing Grafana folder")
    parser.add_argument("--datasource", required=True, help="UID of a Prometheus data source")
    args = parser.parse_args()
    for flag, uid in (("--folder", args.folder), ("--datasource", args.datasource)):
        # An empty or dot UID would reach a different API route. Older Grafana
        # UIDs may hold other characters, so those are escaped, not rejected.
        if uid in ("", ".", ".."):
            sys.exit(f"error: {flag} is not a Grafana UID: {uid!r}")
    grafana = connect()

    # The data source, folder and files are checked before the first write.
    datasource = call(
        grafana,
        "/api/datasources/uid/" + urllib.parse.quote(args.datasource, safe=""),
        missing=f"data source '{args.datasource}' not found",
    )
    if datasource.get("type") != "prometheus":
        sys.exit(f"error: data source '{args.datasource}' is {datasource.get('type')}, not prometheus")
    call(
        grafana,
        "/api/folders/" + urllib.parse.quote(args.folder, safe=""),
        missing=f"folder '{args.folder}' not found",
    )
    files = sorted(Path(__file__).resolve().parent.glob("*.json"))
    if not files:
        sys.exit("error: no dashboard JSON files next to this script")
    dashboards = [(path.name, prepare(path, datasource)) for path in files]
    seen = {}
    for name, dashboard in dashboards:
        # The second file would silently overwrite the first.
        first = seen.setdefault(dashboard["uid"], name)
        if first != name:
            sys.exit(f"error: {name}: same uid as {first}")

    for name, dashboard in dashboards:
        # Never "overwrite": Grafana 10.4 to 11.4 would then replace any
        # dashboard in the folder that has the same title.
        body = {"dashboard": dashboard, "folderUid": args.folder, "overwrite": False}
        if call(grafana, "/api/dashboards/db", body, what=name, stale=True) is None:
            # Already installed: save again on top of the current version.
            path = "/api/dashboards/uid/" + urllib.parse.quote(dashboard["uid"], safe="")
            dashboard["version"] = call(grafana, path, what=name)["dashboard"]["version"]
            call(grafana, "/api/dashboards/db", body, what=name)
        print(f"installed {name} (uid {dashboard['uid']})")


if __name__ == "__main__":
    main()
