from __future__ import annotations

import argparse
import getpass
import os
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypeVar

from garminconnect import (
    Garmin,
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectTooManyRequestsError,
)
from garminconnect.client import token_file_path

DEFAULT_TOKEN_DIR = "~/.config/garmin-mcp/tokens"
LOGIN_CMD = str(Path(sys.executable).with_name("garmin-mcp-login"))

T = TypeVar("T")


def get_token_dir(override: str | None = None) -> Path:
    """Return the expanded token storage path without resolving symlinks."""
    raw = override or os.environ.get("GARMIN_TOKEN_DIR") or DEFAULT_TOKEN_DIR
    # Keep symlinks unresolved so garminconnect performs its own anti-symlink check.
    return Path(raw).expanduser()


def token_json_path(token_dir: Path) -> Path:
    """Return the token JSON file path inside or matching token_dir."""
    return token_file_path(str(token_dir))


def _harden_permissions(token_dir: Path) -> None:
    """Restrict token directory to 0700 and token file to 0600."""
    token_file = token_json_path(token_dir)
    if token_file.parent.exists():
        token_file.parent.chmod(0o700)
    if token_file.exists():
        token_file.chmod(0o600)


class GarminSession:
    """Manage a cached Garmin Connect client backed by saved tokens."""

    def __init__(self, token_dir_override: str | None = None) -> None:
        self._token_dir_override = token_dir_override
        self._client: Any | None = None
        self._login_lock = threading.Lock()

    def reset(self, expected_client: Any | None = None) -> None:
        """Drop the cached Garmin client instance if it matches expected_client."""
        with self._login_lock:
            if expected_client is None or self._client is expected_client:
                self._client = None

    def get_client(self) -> Any:
        """Return an authenticated Garmin client loaded from saved tokens."""
        # The MCP server runs sync tools in worker threads, so parallel calls race to log in.
        with self._login_lock:
            if self._client is not None:
                return self._client

            token_dir = get_token_dir(self._token_dir_override)
            token_file = token_json_path(token_dir)
            if not token_file.is_file():
                raise RuntimeError(
                    f"Garmin tokens not found at {token_file}. "
                    f"Run '{LOGIN_CMD}' in a terminal first."
                )

            garmin = Garmin()
            garmin.login(str(token_dir))
            self._client = garmin
            return garmin

    def call(self, fn: Callable[[Any], T]) -> T:
        """Run a Garmin API call and reload tokens once if auth fails."""
        client = self.get_client()
        try:
            return fn(client)
        except GarminConnectAuthenticationError:
            self.reset(client)
            try:
                return fn(self.get_client())
            except GarminConnectAuthenticationError as exc:
                raise RuntimeError(
                    "Garmin session expired or was rejected. "
                    f"Run '{LOGIN_CMD}' to sign in again."
                ) from exc


session = GarminSession()


def interactive_login(
    email: str,
    password: str,
    token_dir: Path,
    mfa_reader: Callable[[], str] | None = None,
) -> str:
    """Authenticate with Garmin Connect, handle MFA, and save verified tokens."""
    clean_email = email.strip()
    if not clean_email or not password:
        raise ValueError("Email and password are required.")

    # Temporarily hide GARMINTOKENS so Garmin.login performs a fresh credential flow.
    saved_env = os.environ.pop("GARMINTOKENS", None)
    try:
        garmin = Garmin(email=clean_email, password=password, return_on_mfa=True)
        status, client_state = garmin.login()
        if status == "needs_mfa":
            reader = mfa_reader or (lambda: input("Garmin MFA code: ").strip())
            code = reader().strip()
            if not code:
                raise ValueError("MFA code must not be empty.")
            garmin.resume_login(client_state, code)
    finally:
        if saved_env is not None:
            os.environ["GARMINTOKENS"] = saved_env

    # return_on_mfa=True and resume_login skip automatic dump in garminconnect 0.3.21.
    garmin.client.dump(str(token_dir))
    _harden_permissions(token_dir)

    verified = Garmin()
    verified.login(str(token_dir))
    return verified.get_full_name() or clean_email


def check_status(token_dir: Path) -> str:
    """Verify saved tokens and return the authenticated display name."""
    token_file = token_json_path(token_dir)
    if not token_file.is_file():
        raise RuntimeError(f"No token file found at {token_file}.")
    garmin = Garmin()
    garmin.login(str(token_dir))
    return garmin.get_full_name() or "unknown user"


def main(argv: list[str] | None = None) -> int:
    """Run the Garmin Connect CLI login and status utility."""
    parser = argparse.ArgumentParser(
        prog="garmin-mcp-login",
        description="Sign in to Garmin Connect and save OAuth tokens locally.",
    )
    parser.add_argument("--email", help="Garmin Connect account email.")
    parser.add_argument(
        "--token-dir",
        help=f"Token directory override (default: {DEFAULT_TOKEN_DIR}).",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Verify saved tokens without signing in again.",
    )
    args = parser.parse_args(argv)

    token_dir = get_token_dir(args.token_dir)
    token_file = token_json_path(token_dir)

    if args.status:
        try:
            name = check_status(token_dir)
        except (
            RuntimeError,
            ValueError,
            GarminConnectAuthenticationError,
            GarminConnectConnectionError,
            GarminConnectTooManyRequestsError,
        ) as exc:
            print(f"[ERROR] {exc}", file=sys.stderr)
            return 1
        print(f"[OK] Authenticated as {name} (tokens: {token_file})")
        return 0

    email = (args.email or os.environ.get("GARMIN_EMAIL") or input("Garmin email: ")).strip()
    password = os.environ.get("GARMIN_PASSWORD") or getpass.getpass("Garmin password: ")

    try:
        name = interactive_login(email=email, password=password, token_dir=token_dir)
    except (
        ValueError,
        GarminConnectAuthenticationError,
        GarminConnectConnectionError,
        GarminConnectTooManyRequestsError,
    ) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1

    print(f"[OK] Saved Garmin tokens to {token_file} for {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
