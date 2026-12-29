import json
import logging
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import jwt
import pytest
import requests

from plaidcloud.rpc import hub_token
from plaidcloud.rpc.hub_token import PlaidCloudTokenFromHub
from plaidcloud.rpc.logger import LogHandler
from plaidcloud.rpc.rpc_connect import Connect


def _jwt(expires_in, now=None, **claims):
    exp = int(time.time() if now is None else now) + expires_in
    return jwt.encode({'exp': exp, 'sub': 'jane', **claims}, 'a secret of at least 32 bytes, for HS256')


def _refusal(status, body=None):
    """A real response, so that its own `raise_for_status` decides."""
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    return response


@pytest.fixture
def hub(monkeypatch):
    """A notebook server's environment, its token expired, and the hub's answer to it."""
    monkeypatch.setenv('__PLAID_JUPYTER__', 'True')
    monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(-10))
    monkeypatch.setenv('__PLAID_RPC_URI__', 'https://t.plaid.cloud/json-rpc/')
    monkeypatch.setenv('JUPYTERHUB_API_URL', 'http://hub:8081/hub/api')
    monkeypatch.setenv('JUPYTERHUB_API_TOKEN', 'server-token')
    monkeypatch.setenv('__PLAID_RPC_AUTH_TOKEN__', os.environ['KEYCLOAK_ACCESS_TOKEN'])
    monkeypatch.setenv('__PLAID_PROJECT_ID__', 'pid')
    get = mock.MagicMock()
    monkeypatch.setattr(hub_token.requests, 'get', get)
    hub_token._shared_provider.cache_clear()
    return get


@pytest.fixture
def now(monkeypatch):
    """The clock hub_token reads, as a list whose one item is the time."""
    now = [1_000_000.0]
    monkeypatch.setattr(hub_token, 'time', mock.MagicMock(time=lambda: now[0], monotonic=lambda: now[0]))
    return now


def _provider():
    return PlaidCloudTokenFromHub(os.environ['KEYCLOAK_ACCESS_TOKEN'])


class TestPlaidCloudTokenFromHub:

    def test_an_expired_token_is_replaced_by_the_hubs(self, hub):
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        provider = _provider()
        assert [provider(), provider()] == [fresh, fresh]
        hub.assert_called_once()
        assert hub.call_args.args == ('http://hub:8081/hub/api/plaidcloud/token',)
        assert hub.call_args.kwargs == {
            'headers': {'Authorization': 'token server-token'}, 'timeout': 10, 'allow_redirects': False,
        }

    def test_a_token_with_time_left_is_used_without_asking(self, hub, monkeypatch):
        token = _jwt(300)
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', token)
        assert _provider()() == token
        hub.assert_not_called()

    @pytest.mark.parametrize('status', [403, 404, 500])
    def test_a_refusal_leaves_the_old_one_and_names_the_status(self, hub, status):
        hub.return_value = _refusal(status, {'access_token': _jwt(300)})
        provider = _provider()
        with mock.patch.object(hub_token, 'logger') as logger:
            assert provider() == provider() == os.environ['KEYCLOAK_ACCESS_TOKEN']
        hub.assert_called_once()  # not again on every request
        logger.warning.assert_called_once_with(mock.ANY, f'HTTP {status}')
        assert 'restart your server' in logger.warning.call_args.args[0]

    @pytest.mark.parametrize('body', [
        {'access_token': None}, {'access_token': 'garbage'}, {'access_token': _jwt(-5)}, {}, [], None,
        {'access_token': _jwt(300, sub='someone else')}, {'access_token': _jwt(300, iss='another realm')},
        {'access_token': _jwt(300, azp='another client')}, {'access_token': '\ud800'},
    ])
    @pytest.mark.parametrize('time_left', [-10, 30])
    def test_an_answer_that_is_no_use_leaves_the_old_one_and_says_so(self, hub, monkeypatch, body, time_left):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(time_left))
        hub.return_value.json.return_value = body
        with mock.patch.object(hub_token, 'logger') as logger:
            assert _provider()() == os.environ['KEYCLOAK_ACCESS_TOKEN']
        logger.warning.assert_called_once()

    def test_a_token_that_names_no_user_is_refused_even_for_one_that_names_none(self, hub, monkeypatch):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(-10, sub=''))
        hub.return_value.json.return_value = {'access_token': _jwt(300, sub='')}
        assert _provider()() == os.environ['KEYCLOAK_ACCESS_TOKEN']

    def test_a_log_handler_that_calls_plaidcloud_does_not_block(self, hub, monkeypatch):
        """LogHandler sends the warning through a connection that asks this same provider for its token."""
        hub.return_value = _refusal(404)
        rpc = Connect()
        send = mock.Mock(side_effect=ConnectionAbortedError)
        monkeypatch.setattr(requests.Session, 'send', send)
        monkeypatch.setattr(hub_token.logger, 'propagate', False)
        # `emit` reports its own failure through the root logger; keep that off a handler of ours.
        monkeypatch.setattr(logging, 'exception', mock.Mock())
        handler = LogHandler(rpc=rpc)
        hub_token.logger.addHandler(handler)
        try:
            thread = threading.Thread(target=rpc.token_provider, daemon=True)
            thread.start()
            thread.join(5)
            assert not thread.is_alive()
        finally:
            if thread.is_alive():  # let it finish: it holds the handler's lock, which the interpreter takes as it exits
                hub_token._ask_lock.release()
                thread.join(5)
            hub_token.logger.removeHandler(handler)
        send.assert_called_once()
        hub.assert_called_once()

    @pytest.mark.parametrize('time_left, timeout', [(-10, 10), (30, 3)])
    def test_the_hub_gets_less_time_to_answer_while_the_token_works(self, hub, monkeypatch, time_left, timeout):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(time_left))
        hub.side_effect = requests.Timeout
        _provider()()
        assert hub.call_args.kwargs['timeout'] == timeout

    def test_a_renewal_and_a_recovery_are_logged(self, hub, now, monkeypatch):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(-10, now[0]))
        renewed = [mock.MagicMock(**{'json.return_value': {'access_token': _jwt(5, now[0] + 10 * n)}}) for n in (0, 2)]
        hub.side_effect = [renewed[0], _refusal(500), renewed[1]]
        provider = _provider()
        logged = []
        with mock.patch.object(hub_token, 'logger') as logger:
            for _ in range(3):
                provider()
                logged.append((logger.debug.call_count, logger.warning.call_count, logger.info.call_count))
                now[0] += 10
        assert logged == [(1, 0, 0), (1, 1, 0), (1, 1, 1)]

    def test_a_problem_is_logged_again_only_after_it_changes_or_clears(self, hub, now, monkeypatch):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(-10, now[0]))
        renewed = mock.MagicMock(**{'json.return_value': {'access_token': _jwt(5, now[0] + 40)}})
        hub.side_effect = [_refusal(404), _refusal(404), requests.ConnectionError, requests.ConnectionError,
                           renewed, requests.ConnectionError]
        provider = _provider()
        logged = []
        with mock.patch.object(hub_token, 'logger') as logger:
            for _ in range(6):
                provider()
                logged.append(logger.warning.call_count)
                now[0] += 10
        assert logged == [1, 1, 2, 2, 2, 3]

    @pytest.mark.parametrize('time_left, asks', [(61, False), (60, True)])
    def test_a_token_is_replaced_from_a_minute_before_it_expires(self, hub, now, monkeypatch, time_left, asks):
        held, fresh = _jwt(time_left, now[0]), _jwt(300, now[0])
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', held)
        hub.return_value.json.return_value = {'access_token': fresh}
        assert _provider()() == (fresh if asks else held)

    @pytest.mark.parametrize('held, answered, wait', [
        (30, 30, 10),
        (3, 3, 3),  # the hub renews a token only once it has expired, so it answers the same one until then
        (-10, 4, 4),
        (-10, -10, 10),
    ])
    def test_the_hub_is_asked_again_after_10_seconds_or_at_expiry(self, hub, now, monkeypatch, held, answered, wait):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(held, now[0]))
        hub.return_value.json.return_value = {'access_token': _jwt(answered, now[0])}
        provider = _provider()
        provider()
        now[0] += wait - 0.5
        provider()
        hub.assert_called_once()
        now[0] += 0.5
        provider()
        assert hub.call_count == 2

    def test_a_slow_hub_holds_up_only_the_thread_that_asks_while_the_token_works(self, hub, monkeypatch):
        old, fresh = _jwt(30), _jwt(300)
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', old)
        asked, answer = threading.Event(), threading.Event()

        def slow(*args, **kwargs):
            asked.set()
            assert answer.wait(5)
            return mock.MagicMock(**{'json.return_value': {'access_token': fresh}})

        hub.side_effect = slow
        provider = _provider()
        with ThreadPoolExecutor(2) as pool:
            asking = pool.submit(provider)
            try:
                assert asked.wait(5)
                assert pool.submit(provider).result(timeout=2) == old
            finally:
                answer.set()
            assert asking.result(timeout=5) == fresh

    def test_threads_with_an_expired_token_share_one_answer(self, hub):
        fresh = _jwt(300)

        def slow(*args, **kwargs):
            time.sleep(0.1)
            return mock.MagicMock(**{'json.return_value': {'access_token': fresh}})

        hub.side_effect = slow
        provider = _provider()
        with ThreadPoolExecutor(8) as pool:
            answers = [asked.result() for asked in [pool.submit(provider) for _ in range(8)]]
        assert answers == [fresh] * 8
        hub.assert_called_once()

    def test_a_warning_names_the_error_by_type_alone(self, hub):
        """Its text can hold the hub's address."""
        hub.side_effect = requests.ConnectionError('http://hub:8081')
        with mock.patch.object(hub_token, 'logger') as logger:
            _provider()()
        assert logger.warning.call_args.args[1:] == ('ConnectionError',)

    @pytest.mark.skipif(not hasattr(os, 'fork'), reason='needs fork')
    @pytest.mark.skipif(sys.platform == 'darwin', reason='macOS can abort a forked child of a threaded process')
    def test_a_child_forked_while_a_thread_asks_can_ask(self, hub):
        fresh = _jwt(300)
        asked, answer = threading.Event(), threading.Event()

        def slow(*args, **kwargs):
            asked.set()
            answer.wait(10)
            raise requests.ConnectionError

        hub.side_effect = slow
        provider = _provider()
        with ThreadPoolExecutor(1) as pool:
            pool.submit(provider)
            try:
                assert asked.wait(5)
                pid = os.fork()
                if not pid:  # pragma: no cover - the child
                    signal.alarm(5)  # ends a child that waits for the lock
                    status = 1
                    try:
                        hub_token.requests.get = lambda *args, **kwargs: mock.Mock(json=lambda: {'access_token': fresh})
                        status = 0 if provider() == fresh else 1
                    finally:
                        os._exit(status)
                assert os.waitpid(pid, 0)[1] == 0
            finally:
                answer.set()


class TestConnect:
    """Which connections are renewed, through the real Connect."""

    def test_a_bare_connect_sends_the_renewed_token(self, hub, monkeypatch):
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        send = mock.Mock(side_effect=ConnectionAbortedError)
        monkeypatch.setattr(requests.Session, 'send', send)
        with pytest.raises(ConnectionAbortedError):
            Connect().analyze.project.lookup_by_name(name='a project name')
        request = send.call_args.args[0]
        assert request.url.startswith('https://t.plaid.cloud/')
        assert request.headers['Authorization'] == f'Bearer {fresh}'

    def test_connections_share_one_provider(self, hub):
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        assert [Connect().token_provider(), Connect().token_provider()] == [fresh, fresh]
        hub.assert_called_once()

    @pytest.mark.parametrize('name, value', [
        ('__PLAID_JUPYTER__', 'False'),
        ('JUPYTERHUB_API_URL', ''),
        ('__PLAID_RPC_AUTH_TOKEN__', 'a token the user set'),
    ])
    def test_any_other_environment_is_left_alone(self, hub, monkeypatch, name, value):
        monkeypatch.setenv(name, value)
        assert Connect().token_provider is None

    def test_a_callers_own_provider_wins(self, hub):
        def provider():
            return 'mine'

        assert Connect(token_provider=provider).token_provider is provider

    def test_a_connection_given_its_address_and_token_keeps_them(self, hub):
        token = os.environ['KEYCLOAK_ACCESS_TOKEN']
        assert Connect(rpc_uri='https://other.plaid.cloud/json-rpc/', auth_token=token).token_provider is None

    def test_a_token_from_plaid_conf_is_kept(self, hub, monkeypatch, tmp_path):
        """The hub's token must not go to the address in someone's plaid.conf."""
        monkeypatch.delenv('__PLAID_RPC_URI__')
        conf = tmp_path / 'plaid.conf'
        conf.write_text(json.dumps({
            'hostname': 'other.plaid.cloud', 'auth_token': 'theirs', 'user_id': 1, 'client_id': 'id',
            'client_secret': 'secret', 'realm': 'realm', 'workspace_uuid': 'ws',
        }))
        for name in ('__PLAID_WORKSPACE_UUID__', '__PLAID_WORKFLOW_ID__', '__PLAID_STEP_ID__'):
            monkeypatch.setenv(name, '')  # reading plaid.conf sets these; have monkeypatch restore them
        monkeypatch.setattr('plaidcloud.rpc.config.find_plaid_conf', lambda path=None: str(conf))
        rpc = Connect()
        assert (rpc.auth_token, rpc.token_provider) == ('theirs', None)
