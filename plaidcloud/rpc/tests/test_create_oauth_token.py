#!/usr/bin/env python
# coding=utf-8

import time
from unittest import mock

import jwt
import pytest
import requests

from plaidcloud.rpc.create_oauth_token import (
    token_is_expired,
    create_oauth_token,
    refresh_token,
)


def _make_jwt(payload):
    """Helper to create a JWT with the given payload."""
    return jwt.encode(payload, 'secret', algorithm='HS256')


class TestTokenIsExpired:

    def test_expired_token(self):
        token = _make_jwt({'exp': int(time.time()) - 3600})
        assert token_is_expired(token) is True

    def test_valid_token(self):
        token = _make_jwt({'exp': int(time.time()) + 3600})
        assert token_is_expired(token) is False

    def test_no_exp_field(self):
        token = _make_jwt({'sub': 'user'})
        assert token_is_expired(token) is False


class TestCreateOauthToken:

    def test_invalid_grant_type_raises(self):
        with pytest.raises(Exception, match='Invalid grant type'):
            create_oauth_token('invalid_grant', 'client_id', 'secret')

    def test_password_grant_missing_username_raises(self):
        with pytest.raises(Exception, match='Missing username or password'):
            create_oauth_token('password', 'client_id', 'secret')

    def test_password_grant_missing_password_raises(self):
        with pytest.raises(Exception, match='Missing username or password'):
            create_oauth_token('password', 'client_id', 'secret', username='user')

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_client_credentials_grant(self, mock_session_cls):
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {'access_token': 'abc123'}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session

        result = create_oauth_token(
            'client_credentials', 'client_id', 'secret',
            uri='https://auth.example.com/', retry=False,
        )
        assert result == {'access_token': 'abc123'}
        mock_session.post.assert_called_once()
        call_kwargs = mock_session.post.call_args
        assert 'realms/PlaidCloud/protocol/openid-connect/token' in call_kwargs[0][0]

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant(self, mock_session_cls):
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {'access_token': 'token'}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session

        result = create_oauth_token(
            'password', 'client_id', 'secret',
            username='user', password='pass',
            uri='https://auth.example.com/', retry=False,
        )
        assert result == {'access_token': 'token'}
        call_kwargs = mock_session.post.call_args
        assert call_kwargs[1]['data']['username'] == 'user'

    @staticmethod
    def _stub_token_response(mock_session_cls, status, body=None):
        response = mock.MagicMock(status_code=status)
        response.json.return_value = body
        response.raise_for_status.side_effect = requests.HTTPError(response=response)
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.post.return_value = response
        return response

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_refused_names_client_credentials(self, mock_session_cls):
        response = self._stub_token_response(mock_session_cls, 400, {
            'error': 'unauthorized_client',
            'error_description': 'Client not allowed for direct access grants',
        })
        with pytest.raises(requests.HTTPError, match='client_credentials') as exc:
            create_oauth_token('password', 'client_id', 'secret', username='user', password='pass', retry=False)
        assert 'Client not allowed for direct access grants' in str(exc.value)
        assert exc.value.response is response

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_refused_without_description(self, mock_session_cls):
        self._stub_token_response(mock_session_cls, 400, {'error': 'unauthorized_client'})
        with pytest.raises(requests.HTTPError, match="not allowed to use the password grant. Use grant_type"):
            create_oauth_token('password', 'client_id', 'secret', username='user', password='pass', retry=False)

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_401_unauthorized_client_unchanged(self, mock_session_cls):
        """A bad client secret is a 401 unauthorized_client; it must not be reported as a refused grant."""
        response = self._stub_token_response(mock_session_cls, 401, {'error': 'unauthorized_client'})
        with pytest.raises(requests.HTTPError) as exc:
            create_oauth_token('password', 'client_id', 'bad', username='user', password='pass', retry=False)
        assert exc.value.response is response
        assert 'client_credentials' not in str(exc.value)

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_400_invalid_grant_unchanged(self, mock_session_cls):
        response = self._stub_token_response(mock_session_cls, 400, {'error': 'invalid_grant'})
        with pytest.raises(requests.HTTPError) as exc:
            create_oauth_token('password', 'client_id', 'secret', username='user', password='bad', retry=False)
        assert exc.value.response is response
        assert 'client_credentials' not in str(exc.value)

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_400_non_json_body_unchanged(self, mock_session_cls):
        response = self._stub_token_response(mock_session_cls, 400)
        response.json.side_effect = ValueError('not json')
        with pytest.raises(requests.HTTPError) as exc:
            create_oauth_token('password', 'client_id', 'secret', username='user', password='pass', retry=False)
        assert exc.value.response is response
        assert 'client_credentials' not in str(exc.value)

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_password_grant_400_non_dict_body_unchanged(self, mock_session_cls):
        response = self._stub_token_response(mock_session_cls, 400, ['unauthorized_client'])
        with pytest.raises(requests.HTTPError) as exc:
            create_oauth_token('password', 'client_id', 'secret', username='user', password='pass', retry=False)
        assert exc.value.response is response
        assert 'client_credentials' not in str(exc.value)

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_client_credentials_unauthorized_client_unchanged(self, mock_session_cls):
        self._stub_token_response(mock_session_cls, 400, {'error': 'unauthorized_client'})
        with pytest.raises(requests.HTTPError) as exc:
            create_oauth_token('client_credentials', 'client_id', 'secret', retry=False)
        assert 'password grant' not in str(exc.value)


class TestRefreshToken:

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_refresh_token_success(self, mock_session_cls):
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {'access_token': 'new_token', 'refresh_token': 'new_refresh'}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session

        result = refresh_token(
            'refresh_token', 'client_id', 'old_refresh',
            uri='https://auth.example.com/', retry=False,
        )
        assert result['access_token'] == 'new_token'

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_refresh_token_uri_trailing_slash_stripped(self, mock_session_cls):
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session

        refresh_token('refresh_token', 'client_id', 'rt', uri='https://auth.example.com///', retry=False)
        call_args = mock_session.post.call_args
        url = call_args[0][0]
        assert '///' not in url
        assert url.startswith('https://auth.example.com/realms/')

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_refresh_token_retry_true(self, mock_session_cls):
        """Covers the retry=True branch that builds a Retry object."""
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {'access_token': 'tok'}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session
        result = refresh_token('refresh_token', 'cid', 'rt', retry=True)
        assert result['access_token'] == 'tok'


class TestCreateOauthTokenRetry:

    @mock.patch('plaidcloud.rpc.create_oauth_token.requests.Session')
    def test_create_oauth_token_retry_true(self, mock_session_cls):
        """Covers the retry=True branch in create_oauth_token."""
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {'access_token': 'abc'}
        mock_session = mock.MagicMock()
        mock_session.__enter__ = mock.Mock(return_value=mock_session)
        mock_session.__exit__ = mock.Mock(return_value=False)
        mock_session.post.return_value = mock_response
        mock_session_cls.return_value = mock_session

        result = create_oauth_token(
            'client_credentials', 'cid', 'secret', retry=True,
        )
        assert result == {'access_token': 'abc'}
