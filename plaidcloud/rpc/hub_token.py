"""The PlaidCloud access token of a JupyterHub notebook's user, renewed through the hub."""

import functools
import logging
import os
import threading
import time

import jwt
import requests

logger = logging.getLogger(__name__)

#: Ask the hub for the next token this long before the current one expires.
_TOKEN_REFRESH_MARGIN_SECONDS = 60
#: From then on, the longest wait before the hub is asked again. It is shorter when the token expires sooner, since the
#: hub renews a token only once it has expired.
_TOKEN_ASK_INTERVAL_SECONDS = 10


#: Held by the thread that asks the hub.
_ask_lock = threading.Lock()


def _forget_the_parents_lock() -> None:  # pragma: no cover - runs only in a forked child, which reports no coverage
    """The thread that asks the hub is not in a forked child, so a lock it holds there would never be released."""
    global _ask_lock
    _ask_lock = threading.Lock()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_forget_the_parents_lock)


def _claims(token: str | None) -> dict:
    """The token's claims, unverified: PlaidCloud verifies it. Empty for anything that is not a JWT."""
    try:
        return jwt.decode(token, options={'verify_signature': False})
    except (jwt.InvalidTokenError, UnicodeEncodeError):  # the latter for a lone surrogate, which JSON can carry
        return {}


def _holder(token: str | None) -> tuple:
    """Whom the token is for: the user, who is only unique to an issuer, and the client it was issued to."""
    claims = _claims(token)
    return claims.get('iss'), claims.get('sub'), claims.get('azp')


def _time_left(token: str | None) -> float:
    return _claims(token).get('exp', 0) - time.time()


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
        self._problem = None

    def __call__(self) -> str:
        time_left = _time_left(self._token)
        lock = _ask_lock
        problem_changed = renewed = False
        problem = None
        # One thread asks. The others wait for its answer only if the token they have no longer works.
        if time_left <= _TOKEN_REFRESH_MARGIN_SECONDS and lock.acquire(blocking=time_left <= 0):
            try:
                if time.monotonic() >= self._ask_after:
                    token, problem = self._ask_hub_for_token()
                    renewed = token not in (None, self._token)
                    self._token = token or self._token
                    time_left = _time_left(self._token)
                    # The hub may have answered the same token, so ask again no later than when it expires.
                    self._ask_after = time.monotonic() + (
                        min(time_left, _TOKEN_ASK_INTERVAL_SECONDS) if time_left > 0 else _TOKEN_ASK_INTERVAL_SECONDS)
                    problem_changed = problem != self._problem
                    self._problem = problem
            finally:
                lock.release()
        # Only once the lock is released: `LogHandler` sends a record to PlaidCloud, which calls this provider again.
        if problem_changed and problem:
            logger.warning('JupyterHub did not renew the PlaidCloud token (%s). If calls fail with a 401, sign in to '
                           'JupyterHub again and restart your server.', problem)
        elif problem_changed:
            logger.info('JupyterHub answers for the PlaidCloud token again')
        elif renewed:
            logger.debug('JupyterHub renewed the PlaidCloud token')
        return self._token

    def _ask_hub_for_token(self) -> tuple[str | None, str | None]:
        """The hub's token and None, or None and why there is no token to use."""
        try:
            response = requests.get(
                f"{os.environ['JUPYTERHUB_API_URL']}/plaidcloud/token",
                headers={'Authorization': f"token {os.environ['JUPYTERHUB_API_TOKEN']}"},
                timeout=10 if _time_left(self._token) <= 0 else 3,  # a token that still works is not worth a long wait
                allow_redirects=False,
            )
            response.raise_for_status()
            token = response.json()['access_token']
            if _time_left(token) <= 0:
                return None, 'it has no unexpired token'
            if not _claims(token).get('sub'):
                return None, 'its token names no user'
            if _holder(token) != _holder(self._token):  # KEYCLOAK_ACCESS_TOKEN was changed to another one
                return None, 'its token is for another user or client'
            return token, None
        except requests.HTTPError as exc:
            return None, f'HTTP {exc.response.status_code}'
        except (requests.RequestException, KeyError, TypeError) as exc:
            return None, type(exc).__name__


@functools.lru_cache(maxsize=1)
def _shared_provider(token: str) -> PlaidCloudTokenFromHub:
    """One provider for the connections that start with this token, so that a new one starts with the renewed token. Only
    the latest starting token's provider is kept."""
    return PlaidCloudTokenFromHub(token)


def hub_token_provider(auth_token: str) -> PlaidCloudTokenFromHub | None:
    """The `token_provider` for a connection the environment configures with `auth_token`. None unless this is a
    JupyterHub notebook and `auth_token` is what KEYCLOAK_ACCESS_TOKEN holds: any other token is left alone."""
    if (os.environ.get('__PLAID_JUPYTER__') == 'True'
            and os.environ.get('JUPYTERHUB_API_URL')
            and os.environ.get('KEYCLOAK_ACCESS_TOKEN') == auth_token):
        return _shared_provider(auth_token)
    return None
