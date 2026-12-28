#!/usr/bin/env python
# coding=utf-8
"""The PlaidCloud access token of a JupyterHub notebook's user, renewed through the hub."""

import base64
import functools
import json
import logging
import os
import threading
import time

import requests

logger = logging.getLogger(__name__)

#: Ask the hub for the next token this long before the current one expires.
_TOKEN_REFRESH_MARGIN_SECONDS = 60
#: The least time between two asks. The hub renews a token only once it has expired.
_TOKEN_ASK_INTERVAL_SECONDS = 10


def _token_expiry(token: str | None) -> float:
    """The token's `exp`, unverified: it only decides when to ask for the next. 0 for anything that is not a JWT."""
    try:
        payload = token.split('.')[1]
        return float(json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))['exp'])
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return 0


class PlaidCloudTokenFromHub:
    """A `token_provider` for a JupyterHub notebook, called once per request. It supplies the user's PlaidCloud
    (Keycloak) access token, not the JupyterHub token it asks with.

    The hub puts the access token in KEYCLOAK_ACCESS_TOKEN when it starts the server, and nothing updates it there.
    The hub can renew it, so ask for the current one as this one runs out, at the `plaidcloud/token` route that
    PlaidCloud's hub config adds. On a hub without that route, or an unreachable one, the last token stays in use, and
    PlaidCloud refuses it once it has expired."""

    def __init__(self, token: str) -> None:
        self._token = token
        self._ask_after = 0.0
        self._lock = threading.Lock()

    def __call__(self) -> str:
        time_left = _token_expiry(self._token) - time.time()
        # One thread asks. The others wait for its answer only if the token they have no longer works.
        if time_left <= _TOKEN_REFRESH_MARGIN_SECONDS and self._lock.acquire(blocking=time_left <= 0):
            try:
                if time.monotonic() >= self._ask_after:
                    self._token = self._ask_hub_for_token() or self._token
                    time_left = _token_expiry(self._token) - time.time()
                    # The hub may have answered the same token, so ask again no later than when it expires.
                    self._ask_after = time.monotonic() + (
                        min(time_left, _TOKEN_ASK_INTERVAL_SECONDS) if time_left > 0 else _TOKEN_ASK_INTERVAL_SECONDS)
            finally:
                self._lock.release()
        return self._token

    @staticmethod
    def _ask_hub_for_token() -> str | None:
        try:
            response = requests.get(
                f"{os.environ['JUPYTERHUB_API_URL']}/plaidcloud/token",
                headers={'Authorization': f"token {os.environ['JUPYTERHUB_API_TOKEN']}"},
                timeout=10,
                allow_redirects=False,
            )
            response.raise_for_status()
            token = response.json()['access_token']
            problem = 'it has no unexpired token' if _token_expiry(token) <= time.time() else None
        except (requests.RequestException, KeyError, TypeError) as exc:
            token, problem = None, type(exc).__name__
        if problem:
            logger.warning('JupyterHub did not renew the PlaidCloud token (%s). If calls fail with a 401, sign in to '
                           'JupyterHub again and restart your server.', problem)
        return token


@functools.lru_cache(maxsize=1)
def _shared_provider(token: str) -> PlaidCloudTokenFromHub:
    """One provider for every connection in the process, so that a new connection starts with the renewed token."""
    return PlaidCloudTokenFromHub(token)


def hub_token_provider(auth_token: str) -> PlaidCloudTokenFromHub | None:
    """The `token_provider` for a connection the environment configures with `auth_token`. None unless this is a
    JupyterHub notebook and that is the token the hub gave it: one the user set instead is left alone."""
    if (os.environ.get('__PLAID_JUPYTER__') == 'True'
            and os.environ.get('JUPYTERHUB_API_URL')
            and os.environ.get('KEYCLOAK_ACCESS_TOKEN') == auth_token):
        return _shared_provider(auth_token)
    return None
