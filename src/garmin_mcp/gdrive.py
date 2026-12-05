from __future__ import annotations

import argparse
import http.server
import json
import mimetypes
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser
from pathlib import Path
from typing import Any

DEFAULT_GDRIVE_TOKEN_FILE = "~/.config/garmin-mcp/gdrive_tokens.json"
GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
DRIVE_FILES_URL = "https://www.googleapis.com/drive/v3/files"
DRIVE_UPLOAD_URL = "https://www.googleapis.com/upload/drive/v3/files"
DRIVE_ABOUT_URL = "https://www.googleapis.com/drive/v3/about"
DRIVE_SCOPE = "https://www.googleapis.com/auth/drive.file"


def _atomic_write_secret_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.parent.chmod(0o700)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
            handle.write("\n")
        tmp_path.chmod(0o600)
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _load_client_secrets(path: Path) -> tuple[str, str]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    block = raw.get("installed") or raw.get("web") or raw
    client_id = str(block.get("client_id") or "").strip()
    client_secret = str(block.get("client_secret") or "").strip()
    if not client_id or not client_secret:
        raise ValueError(
            f"Invalid Google OAuth client secrets file '{path}': missing client_id or client_secret."
        )
    return client_id, client_secret


def _http_json(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
) -> dict[str, Any]:
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Google API HTTP {exc.code}: {detail}") from exc


def refresh_access_token(token_file: Path) -> dict[str, Any]:
    """Refresh Google Drive OAuth2 access token if missing or expired."""
    resolved = token_file.expanduser()
    if not resolved.is_file():
        raise RuntimeError(
            f"Google Drive tokens not found at {resolved}. Run 'garmin-mcp-gdrive-auth --client-secrets <path>' first."
        )
    tokens = json.loads(resolved.read_text(encoding="utf-8"))
    now = int(time.time())
    if tokens.get("access_token") and int(tokens.get("expires_at", 0)) > now + 60:
        return tokens

    refresh_tok = tokens.get("refresh_token")
    client_id = tokens.get("client_id")
    client_secret = tokens.get("client_secret")
    if not (refresh_tok and client_id and client_secret):
        raise RuntimeError(
            f"Incomplete Google Drive credentials in {resolved}. Re-run 'garmin-mcp-gdrive-auth'."
        )

    form = urllib.parse.urlencode(
        {
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_tok,
            "grant_type": "refresh_token",
        }
    ).encode("utf-8")
    refreshed = _http_json(
        GOOGLE_TOKEN_URL,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data=form,
    )
    tokens["access_token"] = refreshed["access_token"]
    tokens["expires_at"] = now + int(refreshed.get("expires_in", 3600))
    if refreshed.get("refresh_token"):
        tokens["refresh_token"] = refreshed["refresh_token"]
    _atomic_write_secret_json(resolved, tokens)
    return tokens


def _drive_find_item(
    access_token: str, name: str, parent_id: str | None = None, is_folder: bool = False
) -> str | None:
    escaped = name.replace("\\", "\\\\").replace("'", "\\'")
    clauses = [f"name = '{escaped}'", "trashed = false"]
    if parent_id:
        clauses.append(f"'{parent_id}' in parents")
    else:
        clauses.append("'root' in parents")
    if is_folder:
        clauses.append("mimeType = 'application/vnd.google-apps.folder'")
    q = " and ".join(clauses)
    url = f"{DRIVE_FILES_URL}?" + urllib.parse.urlencode(
        {"q": q, "fields": "files(id,name)", "pageSize": "5"}
    )
    res = _http_json(url, headers={"Authorization": f"Bearer {access_token}"})
    files = res.get("files") or []
    return str(files[0]["id"]) if files else None


def _drive_ensure_folder(
    access_token: str, name: str, parent_id: str | None = None
) -> str:
    existing = _drive_find_item(access_token, name, parent_id=parent_id, is_folder=True)
    if existing:
        return existing
    meta: dict[str, Any] = {
        "name": name,
        "mimeType": "application/vnd.google-apps.folder",
    }
    if parent_id:
        meta["parents"] = [parent_id]
    res = _http_json(
        DRIVE_FILES_URL,
        method="POST",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        },
        data=json.dumps(meta).encode("utf-8"),
    )
    return str(res["id"])


def _drive_upsert_file(
    access_token: str, local_path: Path, parent_id: str
) -> str:
    """Create or update a file inside parent_id. Returns 'updated' or 'created'."""
    mime_type, _ = mimetypes.guess_type(local_path.name)
    mime_type = mime_type or "application/octet-stream"
    content = local_path.read_bytes()

    existing_id = _drive_find_item(
        access_token, local_path.name, parent_id=parent_id, is_folder=False
    )
    if existing_id:
        url = f"{DRIVE_UPLOAD_URL}/{existing_id}?uploadType=media"
        _http_json(
            url,
            method="PATCH",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": mime_type,
            },
            data=content,
        )
        return "updated"

    boundary = f"garminmcp-{uuid.uuid4().hex}"
    meta = json.dumps({"name": local_path.name, "parents": [parent_id]}).encode("utf-8")
    body = (
        f"--{boundary}\r\n"
        "Content-Type: application/json; charset=UTF-8\r\n\r\n"
    ).encode("utf-8") + meta + (
        f"\r\n--{boundary}\r\n"
        f"Content-Type: {mime_type}\r\n\r\n"
    ).encode("utf-8") + content + f"\r\n--{boundary}--\r\n".encode("utf-8")

    url = f"{DRIVE_UPLOAD_URL}?uploadType=multipart"
    _http_json(
        url,
        method="POST",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": f"multipart/related; boundary={boundary}",
        },
        data=body,
    )
    return "created"


def upload_dir_to_gdrive(
    local_dir: Path,
    folder_name: str,
    token_file: Path | None = None,
) -> dict[str, Any]:
    """Upload all files in local_dir (and optional charts/ subfolder) to Google Drive."""
    tok_path = (token_file or Path(DEFAULT_GDRIVE_TOKEN_FILE)).expanduser()
    tokens = refresh_access_token(tok_path)
    access_token = str(tokens["access_token"])

    root_folder_id = _drive_ensure_folder(access_token, folder_name)
    updated = 0
    created = 0

    for item in sorted(local_dir.iterdir()):
        if item.is_file():
            action = _drive_upsert_file(access_token, item, root_folder_id)
            if action == "updated":
                updated += 1
            else:
                created += 1

    charts_dir = local_dir / "charts"
    if charts_dir.is_dir():
        charts = [p for p in sorted(charts_dir.iterdir()) if p.is_file()]
        if charts:
            charts_folder_id = _drive_ensure_folder(
                access_token, "charts", parent_id=root_folder_id
            )
            for chart in charts:
                action = _drive_upsert_file(access_token, chart, charts_folder_id)
                if action == "updated":
                    updated += 1
                else:
                    created += 1

    return {
        "folder_name": folder_name,
        "uploaded": updated + created,
        "updated": updated,
        "created": created,
    }


def sync_dir_with_rclone(local_dir: Path, remote: str) -> None:
    """Mirror local_dir to an rclone remote path."""
    if shutil.which("rclone") is None:
        raise RuntimeError(
            "rclone is not installed on PATH. Install rclone or use --gdrive-folder."
        )
    proc = subprocess.run(
        ["rclone", "copy", str(local_dir), remote],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"rclone copy failed ({proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}"
        )


def authorize_gdrive(
    client_secrets_path: Path,
    token_file: Path,
    open_browser: bool = True,
) -> str:
    """Run local OAuth2 loopback flow and save Drive refresh/access tokens."""
    client_id, client_secret = _load_client_secrets(client_secrets_path)
    state_token = secrets.token_urlsafe(24)
    captured: dict[str, str] = {}
    done_event = threading.Event()

    class CallbackHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/callback":
                self.send_response(404)
                self.end_headers()
                return
            params = urllib.parse.parse_qs(parsed.query)
            if params.get("state", [""])[0] != state_token:
                captured["error"] = "OAuth state mismatch."
            elif "error" in params:
                captured["error"] = params["error"][0]
            elif "code" in params:
                captured["code"] = params["code"][0]
            else:
                captured["error"] = "Missing authorization code."
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(
                b"Google Drive authorization complete. You may close this window.\n"
            )
            done_event.set()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), CallbackHandler)
    port = server.server_port
    redirect_uri = f"http://127.0.0.1:{port}/callback"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        auth_url = f"{GOOGLE_AUTH_URL}?" + urllib.parse.urlencode(
            {
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "response_type": "code",
                "scope": DRIVE_SCOPE,
                "access_type": "offline",
                "prompt": "consent",
                "state": state_token,
            }
        )
        print(f"Authorize Google Drive access at:\n{auth_url}\n")
        if open_browser:
            webbrowser.open(auth_url)

        if not done_event.wait(timeout=180):
            raise RuntimeError("Timed out waiting for Google OAuth callback.")
        if "error" in captured:
            raise RuntimeError(f"Google OAuth failed: {captured['error']}")
        code = captured["code"]
    finally:
        server.shutdown()
        server.server_close()

    form = urllib.parse.urlencode(
        {
            "code": code,
            "client_id": client_id,
            "client_secret": client_secret,
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        }
    ).encode("utf-8")
    tok_resp = _http_json(
        GOOGLE_TOKEN_URL,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data=form,
    )
    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "access_token": tok_resp["access_token"],
        "refresh_token": tok_resp.get("refresh_token"),
        "expires_at": int(time.time()) + int(tok_resp.get("expires_in", 3600)),
        "scope": DRIVE_SCOPE,
    }
    _atomic_write_secret_json(token_file, payload)

    about = _http_json(
        f"{DRIVE_ABOUT_URL}?fields=user(displayName,emailAddress)",
        headers={"Authorization": f"Bearer {payload['access_token']}"},
    )
    user = about.get("user") or {}
    return str(user.get("emailAddress") or user.get("displayName") or "authorized user")


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Google Drive OAuth setup and status check."""
    parser = argparse.ArgumentParser(
        prog="garmin-mcp-gdrive-auth",
        description="Authorize Google Drive uploads for garmin-mcp-sync.",
    )
    parser.add_argument(
        "--client-secrets",
        help="Path to Google Cloud Desktop OAuth client_secret.json.",
    )
    parser.add_argument(
        "--token-file",
        default=DEFAULT_GDRIVE_TOKEN_FILE,
        help=f"Token file path (default: {DEFAULT_GDRIVE_TOKEN_FILE}).",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Verify saved Google Drive tokens.",
    )
    parser.add_argument(
        "--no-browser",
        action="store_true",
        help="Print auth URL without opening a web browser.",
    )
    args = parser.parse_args(argv)
    token_file = Path(args.token_file).expanduser()

    try:
        if args.status:
            tokens = refresh_access_token(token_file)
            about = _http_json(
                f"{DRIVE_ABOUT_URL}?fields=user(displayName,emailAddress)",
                headers={"Authorization": f"Bearer {tokens['access_token']}"},
            )
            user = about.get("user") or {}
            who = user.get("emailAddress") or user.get("displayName") or "unknown"
            print(f"[OK] Google Drive connected as {who} (tokens: {token_file})")
            return 0

        if not args.client_secrets:
            raise ValueError("--client-secrets is required unless --status is passed.")
        who = authorize_gdrive(
            Path(args.client_secrets).expanduser(),
            token_file,
            open_browser=not args.no_browser,
        )
        print(f"[OK] Saved Google Drive tokens to {token_file} for {who}")
        return 0
    except (ValueError, RuntimeError, OSError) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
