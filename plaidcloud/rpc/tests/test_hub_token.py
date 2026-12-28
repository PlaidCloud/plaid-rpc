#!/usr/bin/env python
# coding=utf-8

import base64
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest
import requests

from plaidcloud.rpc import hub_token
from plaidcloud.rpc.hub_token import PlaidCloudTokenFromHub
from plaidcloud.rpc.rpc_connect import Connect


def _jwt(expires_in, now=None, **claims):
    exp = int(time.time() if now is None else now) + expires_in
    payload = base64.urlsafe_b64encode(json.dumps({'exp': exp, **claims}).encode()).decode().rstrip('=')
    return f'header.{payload}.signature'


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


def _provider():
    return PlaidCloudTokenFromHub(os.environ.get('KEYCLOAK_ACCESS_TOKEN', 'NOT SET'))


@pytest.mark.parametrize('name', ['', 'a', 'ab', 'abc'])  # every length of base64 padding
def test_token_expiry_reads_exp(name):
    assert hub_token._token_expiry(_jwt(300, 1_000_000, name=name)) == 1_000_300


@pytest.mark.parametrize('token', [None, 'NOT SET', 'a.b.c', 'a.!.c', 'a.e30.c'])  # e30 is {}
def test_token_expiry_of_anything_else_is_0(token):
    assert hub_token._token_expiry(token) == 0


class TestPlaidCloudTokenFromHub:

    def test_an_expired_token_is_replaced_by_the_hubs(self, hub):
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        provider = _provider()
        assert [provider(), provider()] == [fresh, fresh]
        hub.assert_called_once()
        assert hub.call_args.args == ('http://hub:8081/hub/api/plaidcloud/token',)
        assert hub.call_args.kwargs['headers'] == {'Authorization': 'token server-token'}
        assert hub.call_args.kwargs['allow_redirects'] is False

    def test_a_token_with_time_left_is_used_without_asking(self, hub, monkeypatch):
        token = _jwt(300)
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', token)
        assert _provider()() == token
        hub.assert_not_called()

    def test_a_hub_without_the_route_leaves_the_old_one_and_says_so(self, hub):
        hub.return_value.raise_for_status.side_effect = requests.HTTPError('404')
        provider = _provider()
        with mock.patch.object(hub_token, 'logger') as logger:
            assert provider() == provider() == os.environ['KEYCLOAK_ACCESS_TOKEN']
        hub.assert_called_once()  # not again on every request
        assert 'restart your server' in logger.warning.call_args.args[0]

    @pytest.mark.parametrize('body', [{'access_token': None}, {}, [], None])
    def test_a_hub_that_answers_no_token_leaves_the_old_one_and_says_so(self, hub, body):
        hub.return_value.json.return_value = body
        with mock.patch.object(hub_token, 'logger') as logger:
            assert _provider()() == os.environ['KEYCLOAK_ACCESS_TOKEN']
        logger.warning.assert_called_once()

    def test_a_hub_that_answers_an_expired_token_says_so(self, hub):
        hub.return_value.json.return_value = {'access_token': _jwt(-5)}
        with mock.patch.object(hub_token, 'logger') as logger:
            _provider()()
        assert logger.warning.call_args.args[1:] == ('it has no unexpired token',)

    def test_a_token_about_to_expire_is_replaced(self, hub, monkeypatch):
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(30))
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        assert _provider()() == fresh

    def test_the_hub_is_asked_again_no_later_than_expiry(self, hub, monkeypatch):
        """The hub renews a token only once it has expired, so asked before that it answers the same one."""
        now = [1_000_000.0]
        clock = mock.MagicMock(time=lambda: now[0], monotonic=lambda: now[0])
        monkeypatch.setattr(hub_token, 'time', clock)
        old, fresh = _jwt(3, now[0]), _jwt(300, now[0])
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', old)
        hub.return_value.json.side_effect = [{'access_token': old}, {'access_token': fresh}]
        provider = _provider()
        assert [provider(), provider()] == [old, old]
        hub.assert_called_once()
        now[0] += 3
        assert provider() == fresh

    def test_a_start_up_token_that_is_not_a_jwt_is_replaced(self, hub, monkeypatch):
        monkeypatch.delenv('KEYCLOAK_ACCESS_TOKEN')
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        assert _provider()() == fresh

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

    def test_an_unreachable_hub_is_asked_again_later(self, hub, monkeypatch):
        monkeypatch.setattr(hub_token, '_TOKEN_ASK_INTERVAL_SECONDS', 0)
        fresh = _jwt(300)
        answer = mock.MagicMock(**{'json.return_value': {'access_token': fresh}})
        hub.side_effect = [requests.ConnectionError('http://hub:8081'), answer]
        provider = _provider()
        with mock.patch.object(hub_token, 'logger') as logger:
            assert provider() == os.environ['KEYCLOAK_ACCESS_TOKEN']
            assert provider() == fresh
        assert logger.warning.call_args.args[1:] == ('ConnectionError',)  # the type alone, never the hub's address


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
