#!/usr/bin/env python
# coding=utf-8

"""Basic class that allows for a handler that wraps the plaid RPC API.
   Gracefully handles oauth token generation."""

import uuid
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from urllib.parse import urlencode

import requests
import yaml

from plaidcloud.rpc.config import PlaidConfig, PlaidXLConfig
from plaidcloud.rpc.connection.jsonrpc import SimpleRPC

__author__ = 'Charlie Laymon'
__maintainer__ = 'Charlie Laymon <charlie.laymon@tartansolutions.com>'
__copyright__ = '© Copyright 2019-2023, Tartan Solutions, Inc'
__license__ = 'Apache 2.0'


class Connect(PlaidConfig, SimpleRPC):

    """API wrapper class

    Also wraps a configuration object so that configuration is available within the same object

    Example:
        > rpc = Connect()
        > rpc.analyze.query.get_dataframe_from_select(project_id=project_id, query='SELECT 1;')
        [{'SELECT 1': 1}]
    """

    def __init__(self, config_path=None, callable_listener=None, auto_initialize=True,
                 check_allow_transmit=lambda: True, *, rpc_uri='', auth_token='',
                 token_provider=None, workspace_uuid='', project_id='', verify_ssl=None):
        """Sets up initial data

        Args:
            config_path (str, optional): path to config file. Defaults to None
            callable_listener (object): Required for the interactive auth-code flow; a python module containing a method called get_auth_code, which
                returns an auth code after receiving a response from PlaidCloud. This will
                be run in a separate thread.
            auto_initialize (bool): If True, initialize will automatically be called. If False,
                it must be called manually
            allow_transmit (func): Function to be called before making RPC calls to see if the call should actually
                be made. It must take no args and return a boolean value.
            rpc_uri, auth_token, token_provider, workspace_uuid, project_id, verify_ssl: see
                PlaidConfig. Passing rpc_uri configures the connection from these values alone,
                with no environment variables and no plaid.conf.
        """

        self.callable_listener = callable_listener
        # CRL 2022 Due to bizarre behavior caused by inheriting from SimpleRPC, we must always pass a function
        # to check_allow_transmit. Otherwise, when PlainRPCCommon checks for the existence of `self.__check_allow_transmit`,
        # it will find (and try to call) a `Namespace` object and fail. Not sure when this behavior was introduced, but
        # ensuring that we pass a function (not None) corrects this behavior.
        self.allow_transmit_func = check_allow_transmit
        PlaidConfig.__init__(
            self, config_path=config_path, rpc_uri=rpc_uri, auth_token=auth_token,
            token_provider=token_provider, workspace_uuid=workspace_uuid, project_id=project_id,
            verify_ssl=verify_ssl,
        )
        if not self.is_local:
            self.ready()
        elif self.is_local and auto_initialize:
            self.initialize()

    def request_oauth_token(self):  # pragma: no cover
        """Requests a Plaid Oauth token using the auth_code flow.
        Requires a live HTTP listener + browser redirect; exercised only
        via integration tests against a real PlaidCloud instance.
        """
        # Step 0: A listener to await the redirect from PlaidCloud after step 1. The library no longer ships one
        # (the bundled one never worked and did not check the OAuth state), so the caller must supply it.
        if self.callable_listener is None:
            raise RuntimeError('The auth-code flow needs a callable_listener; pass one, an auth_token, or client_credentials.')

        # Step 1: Request an auth code from plaidcloud
        state = str(uuid.uuid4())
        token_params = {
            'response_type': 'code',
            'client_id': self.client_id,
            'redirect_uri': self.redirect_uri,
            'scope': 'analyze document identity',
            'state': state
        }
        final_token_uri = self.token_uri + '?' + urlencode(token_params)
        executor = ThreadPoolExecutor(max_workers=1)
        future = executor.submit(self.callable_listener.get_auth_code)

        def future_callback(f):
            self.auth_code_callback(f.result())
        future.add_done_callback(future_callback)
        # Now send the request to invoke the listener
        requests.get(final_token_uri)

    def auth_code_callback(self, auth_code):
        """Called when the auth code listener receives a code

        Args:
            auth_code (str): The auth code returned by PlaidCloud"""

        self.auth_code = auth_code
        self.auth_token_from_auth_code(auth_code)
        self.ready()

    def auth_token_from_auth_code(self, authorization_code, client_credentials=False):
        """Exchanges an authorization code for an auth token."""
        post_data = {
            'grant_type': 'client_credentials' if client_credentials else 'authorization_code',
            'client_id': str(self.client_id),
            'client_secret': str(self.client_secret),
        }
        if not client_credentials:
            post_data['code'] = str(authorization_code)
        result = requests.post(self.token_uri, data=post_data)

        if result.status_code != requests.codes.get('ok'):
            raise Exception('Error requesting oauth token from PlaidCloud. Reason: {} ({})'.format(result.reason, result.text))

        self.auth_token = result.json()['access_token']

        # Save token to the config
        self.config['auth_token'] = self.auth_token
        with open(self.cfg_path, 'w') as config_file:
            config_file.write(yaml.safe_dump(self.config))

    def get_auth_token(self):
        post_data = {
            'grant_type': 'client_credentials',
            'client_id': str(self.client_id),
            'client_secret': str(self.client_secret)
        }
        result = requests.post(self.token_uri, data=post_data)
        if result.status_code != requests.codes.get('ok'):
            raise Exception('Error requesting oauth token from PlaidCloud. Reason: {} ({})'.format(result.reason, result.text))

        return result.json()['access_token']

    def initialize(self):
        """Connects to PlaidCloud. If need be, this also sends the user to PlaidCloud to request a token"""

        if self.auth_token:
            self.ready()
        elif self.grant_type == "client_credentials":
            self.auth_token = self.get_auth_token()
            self.ready()
        else:
            if not self.auth_code:
                # No code OR token. Run through the whole auth process
                self.request_oauth_token()
            else:
                # We can skip to requesting the token.
                self.auth_token_from_auth_code(self.auth_code)
                self.ready()

    def ready(self):
        """Call SimpleRPC __init__ once we have an auth token"""
        # SimpleRPC resolves a callable per request, so a token_provider gives each request a
        # fresh token rather than one captured at connection time.
        # self.verify_ssl reads PlaidConfig's value, not SimpleRPC's same-named property:
        # PlaidConfig precedes SimpleRPC in this class's MRO and holds a plain class attribute,
        # which an instance attribute shadows. Without this argument SimpleRPC coerced its own
        # None default to False and disabled certificate verification on every call (sc-23168).
        SimpleRPC.__init__(self, self.token_provider or self.auth_token, uri=self.rpc_uri,
                           verify_ssl=self.verify_ssl,
                           check_allow_transmit=self.allow_transmit_func)


class PlaidXLConnect(SimpleRPC, PlaidXLConfig):
    """Connection class for PlaidXL that takes params in the constructor

    Also wraps a configuration object so that configuration is available within the same object

    Example:
        > pxlrpc = PlaidXLConnect(rpc_uri='https://127.0.0.1/json-rpc', auth_token='mytoken', workspace_id='sometenantid')
        > pxlrpc.analyze.query.get_dataframe_from_select(project_id=project_id, query='SELECT 1;')
        [{'SELECT 1': 1}]
    """

    def __init__(self, *, rpc_uri: str, auth_token: str, workspace_id: str = '', project_id: str = '',
                 verify_ssl: bool = True):
        PlaidXLConfig.__init__(self, rpc_uri=rpc_uri, auth_token=auth_token, workspace_id=workspace_id,
                               project_id=project_id)
        # PlaidXL reaches a tenant over REST alone; it must never fall back to /json-rpc.
        SimpleRPC.__init__(self, self.auth_token, uri=self.rpc_uri, verify_ssl=verify_ssl, rest_only=True,
                           # PlaidXL is the surface most exposed to a corporate TLS-inspecting proxy whose root CA is in
                           # the OS trust store but not certifi's: verify this connection against the OS store, on its
                           # own sessions only (never process-wide, which would break verify_ssl=False elsewhere).
                           os_trust_store=True,
                           headers={'X-PlaidCloud-Client': f'plaidxl/{version("plaidcloud-rpc")}'})
