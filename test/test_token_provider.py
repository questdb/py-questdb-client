#!/usr/bin/env python3

################################################################################
##     ___                  _   ____  ____
##    / _ \ _   _  ___  ___| |_|  _ \| __ )
##   | | | | | | |/ _ \/ __| __| | | |  _ \
##   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
##    \__\_\\__,_|\___||___/\__|____/|____/
##
##  Copyright (c) 2014-2019 Appsicle
##  Copyright (c) 2019-2025 QuestDB
##
##  Licensed under the Apache License, Version 2.0 (the "License");
##  you may not use this file except in compliance with the License.
##  You may obtain a copy of the License at
##
##  http://www.apache.org/licenses/LICENSE-2.0
##
##  Unless required by applicable law or agreed to in writing, software
##  distributed under the License is distributed on an "AS IS" BASIS,
##  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
##  See the License for the specific language governing permissions and
##  limitations under the License.
##
################################################################################

"""Rotating Bearer-token providers: ``RefreshingTokenProvider``, application
providers, and ``bearer_token_provider=`` on senders and ``questdb.connect``.

Requires the compiled extension: run with ``PYTHONPATH=src python -m unittest
test_token_provider`` after building in place.
"""

import collections
import datetime
import gc
import importlib.util
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import weakref

import questdb
from questdb import _client
from questdb.auth import (
    BearerTokenProvider,
    ExpiringToken,
    RefreshingTokenProvider,
    TokenSource,
    TokenUnavailableError,
)

from mock_server import HttpServer
from qwp_ws_ack_server import QwpAckServer
from qwp_egress_failover_server import EgressFailoverServer

try:
    import pandas as pd
except ImportError:
    pd = None

try:
    import pyarrow as pa
except ImportError:
    pa = None

UTC = datetime.timezone.utc


def _counting_source(lifetime=3600):
    calls = []

    def source():
        calls.append(1)
        return ExpiringToken.expires_in(f'T{len(calls)}', lifetime)

    return source, calls


def _await(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('timed out')
        time.sleep(0.005)


def _establish(sender):
    try:
        sender.establish()
    finally:
        sender.close()


def _flush_one_row(sender):
    try:
        sender.establish()
        sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
        sender.flush()
    finally:
        sender.close()


def _collect_until(predicate):
    def collected():
        gc.collect()
        return predicate()

    _await(collected)


def _last_failure(provider):
    """The provider's most recent failed fetch, once one is recorded.

    A ``token()`` that gives up after ``cold_wait`` can return before the
    refresher thread has run the source at all, so the failure may not be
    recorded yet when it raises.
    """
    _await(lambda: provider.status.last_failure is not None)
    return provider.status.last_failure


class ExpiringTokenTest(unittest.TestCase):
    def test_expiry_forms(self):
        at = datetime.datetime(2030, 1, 1, tzinfo=UTC)
        self.assertEqual(ExpiringToken('t', at).expires_at, at)
        east = at.astimezone(datetime.timezone(datetime.timedelta(hours=2)))
        self.assertIs(ExpiringToken('t', east).expires_at.tzinfo, UTC)
        self.assertEqual(ExpiringToken('t', east).expires_at, at)
        self.assertEqual(
            ExpiringToken('t', 1.5e9).expires_at,
            datetime.datetime.fromtimestamp(1.5e9, UTC))
        token = ExpiringToken.expires_in(
            't', datetime.timedelta(minutes=5), refresh_at=1.6e9)
        self.assertAlmostEqual(
            token.expires_at.timestamp(), time.time() + 300, delta=5)
        self.assertEqual(
            token.refresh_at, datetime.datetime.fromtimestamp(1.6e9, UTC))
        self.assertIsNone(ExpiringToken('t', at).refresh_at)

    def test_expiry_compares_with_the_providers_status(self):
        # Both report a timezone-aware datetime; the provider keeps
        # whole milliseconds.
        token = ExpiringToken.expires_in('t', 3600)
        with RefreshingTokenProvider(lambda: token) as provider:
            self.assertTrue(provider.await_ready(10))
            gap = token.expires_at - provider.status.token_expires_at
        self.assertGreaterEqual(gap, datetime.timedelta(0))
        self.assertLessEqual(gap, datetime.timedelta(milliseconds=1))

    def test_invalid_values_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'timezone-aware'):
            ExpiringToken('t', datetime.datetime(2030, 1, 1))
        with self.assertRaises(TypeError):
            ExpiringToken(b't', 1e9)
        with self.assertRaises(TypeError):
            ExpiringToken('t', '2030-01-01')
        with self.assertRaises(ValueError):
            ExpiringToken.expires_in('t', -1)

    def test_the_latest_instant_means_no_expiry(self):
        # Regression: `datetime.max` rounded past the year 9999 as a float
        # and was rejected, so a source could not say that its token does
        # not expire. It counts as 9999-12-31T23:59:59.999Z, the latest
        # instant the client represents, which the status then reports.
        never = datetime.datetime.max.replace(tzinfo=UTC)
        self.assertEqual(ExpiringToken('t', never).expires_at, never)
        with RefreshingTokenProvider(lambda: ('t', never)) as provider:
            self.assertTrue(provider.await_ready(10))
            self.assertEqual(provider.token(), 't')
            self.assertEqual(
                provider.status.token_expires_at,
                datetime.datetime(
                    9999, 12, 31, 23, 59, 59, 999000, tzinfo=UTC))
        # Its UTC instant, not the wall-clock fields, must be in range.
        west = datetime.timezone(datetime.timedelta(hours=-5))
        with self.assertRaisesRegex(ValueError, 'Python datetime'):
            ExpiringToken('t', datetime.datetime.max.replace(tzinfo=west))

    def test_expiry_must_fit_a_datetime_snapshot(self):
        for keyword in ('expires_at', 'refresh_at'):
            for value in (1e12, -1e12, 10**400, -(10**400)):
                with self.subTest(keyword=keyword, value=value):
                    args = {'expires_at': 2e9, keyword: value}
                    with self.assertRaisesRegex(
                            ValueError, 'Python datetime') as caught:
                        ExpiringToken('t', **args)
                    self.assertIsInstance(caught.exception, questdb.QuestDBError)
                    self.assertEqual(
                        caught.exception.code,
                        questdb.QuestDBErrorCode.ConfigError)

    def test_repr_never_shows_the_token(self):
        token = ExpiringToken('SENTINEL-secret', 2e9)
        text = repr(token)
        self.assertNotIn('SENTINEL', text)
        self.assertIn('15 chars', text)
        self.assertIn('expires_at=2033-05-18T03:33:20+00:00', text)
        # The attributes are writable; repr must survive any value.
        for value in (1e12, 'soon', None):
            token.expires_at = value
            self.assertIn(f'expires_at={value!r}', repr(token))


class TokenUnavailableErrorTest(unittest.TestCase):
    def test_classification(self):
        retryable = TokenUnavailableError('blip', retry_after=2.5)
        self.assertIsInstance(retryable, questdb.QuestDBError)
        self.assertTrue(retryable.retryable)
        self.assertEqual(retryable.retry_after, 2.5)
        self.assertEqual(retryable.code, questdb.QuestDBErrorCode.SocketError)
        permanent = TokenUnavailableError(
            'misconfigured', retryable=False,
            retry_after=datetime.timedelta(seconds=1))
        self.assertFalse(permanent.retryable)
        self.assertEqual(permanent.retry_after, 1.0)
        self.assertEqual(permanent.code, questdb.QuestDBErrorCode.AuthError)


class InvalidArgumentErrorTest(unittest.TestCase):
    """A bad argument to the token-provider API raises the built-in error
    Python code expects, which is also a QuestDBError with code ConfigError,
    as OidcDeviceAuth and the PG-wire adapters raise OidcConfigError."""

    def assertConfigError(self, builtin, call):
        with self.assertRaises(builtin) as caught:
            call()
        self.assertIsInstance(caught.exception, questdb.QuestDBError)
        self.assertEqual(
            caught.exception.code, questdb.QuestDBErrorCode.ConfigError)

    def test_constructors(self):
        source, _ = _counting_source()

        class NotAMethod:
            fetch_token = 'not-a-method'

        cases = (
            (TypeError, lambda: RefreshingTokenProvider(42)),
            (TypeError, lambda: RefreshingTokenProvider(NotAMethod())),
            (TypeError, lambda: RefreshingTokenProvider(source, cold_wait='30')),
            (ValueError, lambda: RefreshingTokenProvider(source, cold_wait=-1)),
            (TypeError, lambda: RefreshingTokenProvider(source, name=42)),
            (ValueError, lambda: RefreshingTokenProvider(source, name='  ')),
            (ValueError,
             lambda: RefreshingTokenProvider(source, name='name\ud800')),
            (TypeError, lambda: ExpiringToken(b't', 1e9)),
            (TypeError, lambda: ExpiringToken('t', '2030-01-01')),
            (ValueError,
             lambda: ExpiringToken('t', datetime.datetime(2030, 1, 1))),
            (ValueError, lambda: ExpiringToken('t', 1e12)),
            (ValueError, lambda: ExpiringToken.expires_in('t', -1)),
            (TypeError, lambda: TokenUnavailableError('x', retry_after='1')))
        for index, (builtin, call) in enumerate(cases):
            with self.subTest(index=index):
                self.assertConfigError(builtin, call)

    def test_methods(self):
        source, _ = _counting_source()
        with RefreshingTokenProvider(source) as provider:
            cases = (
                (TypeError, lambda: provider.await_ready('1')),
                (ValueError, lambda: provider.await_ready(-1)),
                (TypeError, lambda: provider.close(wait=True, timeout='1')),
                (TypeError, lambda: provider.on_rejected(None)),
                (TypeError, lambda: provider.on_rejected('t', '401')),
                (ValueError, lambda: provider.on_rejected('t', 2 ** 70)),
                (ValueError, lambda: provider.on_rejected('t\ud800')))
            for index, (builtin, call) in enumerate(cases):
                with self.subTest(index=index):
                    self.assertConfigError(builtin, call)
            self.assertFalse(provider.closed)

    def test_oversized_integer_durations(self):
        source, _ = _counting_source()
        with RefreshingTokenProvider(source) as provider:
            for value in (10**400, -(10**400)):
                cases = (
                    lambda: RefreshingTokenProvider(source, cold_wait=value),
                    lambda: ExpiringToken.expires_in('t', value),
                    lambda: TokenUnavailableError('x', retry_after=value),
                    lambda: provider.await_ready(value),
                    lambda: provider.close(wait=True, timeout=value))
                for index, call in enumerate(cases):
                    with self.subTest(value=value, index=index):
                        self.assertConfigError(ValueError, call)
            self.assertFalse(provider.closed)

    def test_provider_keyword_arguments(self):
        from questdb.auth import OidcDeviceAuth

        class OverridingAuth(OidcDeviceAuth):
            def token(self):
                return 'T'

        endpoints = dict(
            device_authorization_endpoint='https://idp.example/device',
            token_endpoint='https://idp.example/token',
            interactive=False,
            open_browser=False)
        attach = (
            lambda **kw: questdb.Sender.from_conf(
                'ws::addr=127.0.0.1:9000;', **kw),
            lambda **kw: questdb.Sender('http', '127.0.0.1', 9000, **kw),
            lambda **kw: questdb.connect(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;', **kw))

        class Uninitialized(RefreshingTokenProvider):
            def __init__(self):
                pass

        with OidcDeviceAuth('questdb', **endpoints) as auth, \
                OverridingAuth('questdb', **endpoints) as overriding:
            arguments = (
                (TypeError, {'bearer_token_provider': 42}),
                (TypeError, {'bearer_token_provider': auth}),
                (ValueError, {'bearer_token_provider': Uninitialized()}),
                (TypeError, {'oidc_auth': 42}),
                (TypeError, {'oidc_auth': overriding}),
                (ValueError, {'oidc_auth': OidcDeviceAuth.__new__(
                    OidcDeviceAuth)}))
            for index, call in enumerate(attach):
                for case, (builtin, kw) in enumerate(arguments):
                    with self.subTest(index=index, case=case):
                        self.assertConfigError(
                            builtin, lambda: call(**kw))

    def test_a_source_failure_names_the_builtin_error(self):
        # The message a client sees names the built-in, not the private
        # class of the error.
        cases = (
            ('ValueError: "expires_at" must be a timezone-aware datetime',
             lambda: ExpiringToken('t', datetime.datetime(2030, 1, 1))),
            ('TypeError: "token" must be a str',
             lambda: ExpiringToken(b't', 1e9)))
        for expected, source in cases:
            with self.subTest(expected=expected):
                with RefreshingTokenProvider(
                        source, cold_wait=0.02) as provider:
                    with self.assertRaises(TokenUnavailableError):
                        provider.token()
                    message = _last_failure(provider).message
                    self.assertTrue(message.startswith(expected), message)


class RefreshingTokenProviderTest(unittest.TestCase):
    def test_serves_the_sources_token(self):
        source, calls = _counting_source()
        with RefreshingTokenProvider(source, name='test') as provider:
            self.assertTrue(provider.await_ready(10))
            self.assertEqual(provider.token(), 'T1')
            self.assertEqual(
                provider.headers(), {'Authorization': 'Bearer T1'})
            status = provider.status
            self.assertFalse(status.closed)
            self.assertEqual(status.consecutive_failures, 0)
            self.assertIsNone(status.last_failure)
            self.assertGreater(
                status.token_expires_at,
                datetime.datetime.now(UTC) + datetime.timedelta(minutes=50))
            self.assertEqual(len(calls), 1)
        self.assertTrue(provider.closed)

    def test_accepts_every_source_shape(self):
        AccessToken = collections.namedtuple(
            'AccessToken', ['token', 'expires_on'])
        AccessTokenInfo = collections.namedtuple(
            'AccessTokenInfo', ['token', 'expires_on', 'refresh_on'])
        now = int(time.time())

        class Source:
            def fetch_token(self):
                return ('object-source', now + 3600)

        class CallableWithAttribute:
            fetch_token = 'not-a-method'

            def __call__(self):
                return ('callable-source', now + 3600)

        shapes = [
            (lambda: ExpiringToken('expiring', now + 3600), 'expiring'),
            (lambda: ('tuple', now + 3600), 'tuple'),
            (lambda: ('tuple3', now + 3600, now + 1800), 'tuple3'),
            (lambda: AccessToken('azure-like', now + 3600), 'azure-like'),
            (lambda: AccessTokenInfo('azure-info', now + 3600, now + 1800),
             'azure-info'),
            (Source(), 'object-source'),
            (CallableWithAttribute(), 'callable-source'),
        ]
        for source, expected in shapes:
            with self.subTest(expected=expected):
                with RefreshingTokenProvider(source) as provider:
                    self.assertEqual(provider.token(), expected)

    def test_a_classified_failure_reaches_the_caller(self):
        def source():
            raise TokenUnavailableError(
                'identity not assigned', retryable=False, retry_after=5)

        # A `cold_wait` below the source's `retry_after` returns as soon as
        # the first fetch fails; it only has to outlast a slow first fetch.
        with RefreshingTokenProvider(source, cold_wait=2) as provider:
            with self.assertRaises(TokenUnavailableError) as caught:
                provider.token()
            self.assertFalse(caught.exception.retryable)
            self.assertIsNotNone(caught.exception.retry_after)
            self.assertIn('identity not assigned', str(caught.exception))
            failure = _last_failure(provider)
            self.assertFalse(failure.retryable)
            self.assertEqual(failure.message, 'identity not assigned')
            self.assertEqual(failure.retry_after, 5.0)

    def test_an_unclassified_exception_is_a_retryable_failure(self):
        def source():
            raise RuntimeError('idp unreachable')

        with RefreshingTokenProvider(
                source, cold_wait=0.2, backoff_initial=0.01,
                backoff_max=0.02) as provider:
            with self.assertRaises(TokenUnavailableError) as caught:
                provider.token()
            self.assertTrue(caught.exception.retryable)
            failure = _last_failure(provider)
            self.assertTrue(failure.retryable)
            self.assertIn('RuntimeError: idp unreachable', failure.message)

    def test_a_wrong_result_is_a_retryable_failure(self):
        with RefreshingTokenProvider(
                lambda: 'just-a-string', cold_wait=0.2) as provider:
            with self.assertRaises(TokenUnavailableError):
                provider.token()
            self.assertIn('ExpiringToken', _last_failure(provider).message)

    def test_a_sources_invalid_api_call_stays_retryable(self):
        # Only an application provider can stop its clients with
        # InvalidApiCall. A source's sink refuses the terminal failure, so it
        # counts as retryable like any other exception: closing the provider
        # is what stops its clients.
        def source():
            raise questdb.QuestDBError(
                questdb.QuestDBErrorCode.InvalidApiCall, 'source retired')

        with RefreshingTokenProvider(
                source, cold_wait=0.2, backoff_initial=0.01,
                backoff_max=0.02) as provider:
            with self.assertRaises(TokenUnavailableError) as caught:
                provider.token()
            self.assertTrue(caught.exception.retryable)
            failure = _last_failure(provider)
            self.assertTrue(failure.retryable)
            self.assertIn('QuestDBError: source retired', failure.message)
            self.assertFalse(provider.closed)

    def test_on_rejected_forces_a_refresh(self):
        source, calls = _counting_source()
        with RefreshingTokenProvider(source) as provider:
            self.assertEqual(provider.token(), 'T1')
            provider.on_rejected('T1', 401)
            self.assertEqual(provider.token(), 'T2')
            # Rate limited, and stale or non-401 rejections are ignored.
            provider.on_rejected('T2', 401)
            provider.on_rejected('T1', 401)
            provider.on_rejected('T2', 403)
            self.assertEqual(provider.token(), 'T2')
            self.assertEqual(len(calls), 2)

    def test_a_past_refresh_hint_does_not_spin_the_refresher(self):
        # Without a minimum spacing, a hint already past on receipt started
        # the next fetch at once, over and over: about 40k calls in 0.3 s.
        # 0.0004 s rounds to 0 ms. One fetch a millisecond at most allows 300.
        calls = []

        def source():
            calls.append(1)
            now = time.time()
            return ExpiringToken('t', now + 3600, refresh_at=now - 1)

        for interval in (0, 0.0004):
            with self.subTest(min_refresh_interval=interval):
                calls.clear()
                with RefreshingTokenProvider(
                        source, min_refresh_interval=interval) as provider:
                    self.assertTrue(provider.await_ready(10))
                    time.sleep(0.3)
                self.assertLess(len(calls), 2000)

    def test_close_can_drain_an_active_source_with_a_deadline(self):
        entered = threading.Event()
        release = threading.Event()

        def source():
            entered.set()
            release.wait(10)
            return ExpiringToken.expires_in('valid', 3600)

        provider = RefreshingTokenProvider(source)
        try:
            self.assertTrue(entered.wait(5))
            with self.assertRaises(TimeoutError):
                provider.close(wait=True, timeout=0.01)
            self.assertTrue(provider.closed)
        finally:
            release.set()
            provider.close(wait=True, timeout=datetime.timedelta(seconds=5))

    def test_close_waits_beyond_the_lock_timeout_limit(self):
        # Both exceed `threading.TIMEOUT_MAX`, where a single lock wait raises
        # OverflowError instead of waiting.
        for timeout in (sys.maxsize, datetime.timedelta.max):
            with self.subTest(timeout=timeout):
                entered = threading.Event()
                release = threading.Event()

                def source():
                    entered.set()
                    release.wait(10)
                    return ExpiringToken.expires_in('valid', 3600)

                provider = RefreshingTokenProvider(source)
                try:
                    self.assertTrue(entered.wait(5))
                    threading.Timer(0.1, release.set).start()
                    provider.close(wait=True, timeout=timeout)
                    self.assertTrue(provider.closed)
                finally:
                    release.set()
                    provider.close(wait=True, timeout=5)

    def test_huge_durations_mean_a_long_wait(self):
        # A duration beyond the uint64 millisecond range used to reach an
        # undefined double-to-integer conversion, which yields 0 on some
        # platforms: "wait forever" became no wait at all.
        entered = threading.Event()
        release = threading.Event()

        def source():
            entered.set()
            release.wait(10)
            return ExpiringToken.expires_in('slow', 3600)

        provider = RefreshingTokenProvider(
            source, cold_wait=sys.maxsize, backoff_max=sys.maxsize,
            retry_after_max=1e300)
        try:
            self.assertTrue(entered.wait(5))
            threading.Timer(0.1, release.set).start()
            self.assertTrue(provider.await_ready(timeout=sys.maxsize))
            self.assertEqual(provider.token(), 'slow')
        finally:
            release.set()
            provider.close(wait=True, timeout=5)

    def test_a_huge_retry_after_keeps_the_sources_classification(self):
        # Converting it to int64 milliseconds used to overflow, and the
        # failure was then reported as an unclassified "callback failed".
        def source():
            raise TokenUnavailableError(
                'busy', retryable=False, retry_after=1e300)

        with RefreshingTokenProvider(source, cold_wait=0.05) as provider:
            with self.assertRaises(TokenUnavailableError):
                provider.token()
            failure = _last_failure(provider)
        self.assertIn('busy', failure.message)
        self.assertFalse(failure.retryable)
        self.assertIsNotNone(failure.retry_after)
        self.assertGreater(failure.retry_after, 0)

    def test_close_waits_for_a_source_call_that_has_begun(self):
        # Hold the refresher inside `Event.clear()` -- Python code, so a
        # thread switch can land there -- on its way into the source, and
        # close meanwhile. Either close waits for the call, or the call sees
        # the close and never runs the source; it used to run it after
        # `close(wait=True)` had already returned.
        at_clear = threading.Event()
        resume = threading.Event()
        finished = threading.Event()
        calls = []
        Event = threading.Event

        class HeldEvent(Event):
            def clear(self):
                if (threading.current_thread() is not threading.main_thread()
                        and not at_clear.is_set()):
                    at_clear.set()
                    resume.wait(10)
                super().clear()

            def set(self):
                super().set()
                if threading.current_thread() is not threading.main_thread():
                    finished.set()

        def source():
            calls.append(1)
            return ExpiringToken.expires_in('valid', 3600)

        threading.Event = HeldEvent
        try:
            provider = RefreshingTokenProvider(source)
        finally:
            threading.Event = Event
        try:
            self.assertTrue(at_clear.wait(5))
            provider.close(wait=True, timeout=5)
        finally:
            resume.set()
        self.assertTrue(finished.wait(5))
        self.assertEqual(calls, [])

    def test_source_cannot_wait_for_its_own_close(self):
        ready = threading.Event()
        completed = threading.Event()
        errors = []

        def source():
            ready.wait(5)
            try:
                provider.close(wait=True)
            except BaseException as exc:
                errors.append(exc)
            finally:
                completed.set()
            return ExpiringToken.expires_in('valid', 3600)

        provider = RefreshingTokenProvider(source)
        ready.set()
        try:
            self.assertTrue(completed.wait(5))
            self.assertEqual(len(errors), 1)
            self.assertIsInstance(errors[0], questdb.QuestDBError)
            self.assertIs(errors[0].code, questdb.QuestDBErrorCode.InvalidApiCall)
        finally:
            provider.close(wait=True, timeout=5)

    def test_real_shutdown_after_draining_a_native_source(self):
        script = textwrap.dedent('''
            import sys, threading
            from questdb.auth import RefreshingTokenProvider, ExpiringToken
            print('__QDB_BEGIN_FINALIZATION__', file=sys.stderr, flush=True)
            entered = threading.Event()
            release = threading.Event()
            def source():
                entered.set()
                assert release.wait(5)
                return ExpiringToken.expires_in('valid', 3600)
            provider = RefreshingTokenProvider(source)
            assert entered.wait(5)
            try:
                provider.close(wait=True, timeout=0)
            except TimeoutError:
                pass
            else:
                raise AssertionError('active source was not observed')
            release.set()
            provider.close(wait=True, timeout=5)
        ''')
        # In-place CI builds add src to sys.path only in the parent. Resolve
        # the same package in the child, whether built in place or wheel-installed.
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        result = subprocess.run(
            [sys.executable, '-c', script], env=env, capture_output=True,
            text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        # Import-time PyPy/Cython warnings are unrelated to source draining or
        # shutdown. Keep checking every diagnostic after the imports, including
        # unraisable exceptions emitted during interpreter finalization.
        _, marker, diagnostics = result.stderr.partition(
            '__QDB_BEGIN_FINALIZATION__\n')
        self.assertTrue(marker, result.stderr)
        self.assertEqual(diagnostics, '')

    def test_close_ends_every_holder(self):
        source, _ = _counting_source()
        provider = RefreshingTokenProvider(source)
        self.assertTrue(provider.await_ready(10))
        provider.close()
        provider.close()
        self.assertTrue(provider.closed)
        with self.assertRaises(TokenUnavailableError) as caught:
            provider.token()
        self.assertFalse(caught.exception.retryable)
        self.assertIn('closed', str(caught.exception))
        self.assertFalse(provider.await_ready(0.1))

    def test_the_gil_is_released_while_waiting(self):
        # token() waits for a source that only another Python thread releases,
        # after running for a while. Were the GIL held for the wait, neither
        # that thread nor the source could run, and token() would fail after
        # cold_wait. Causal, so a slow or loaded machine only makes it slower.
        gate = threading.Event()

        def slow_source():
            gate.wait(10)
            return ExpiringToken.expires_in('slow', 3600)

        def run_python_then_release():
            for _ in range(10):
                time.sleep(0.005)  # Each wake-up re-acquires the GIL.
            gate.set()

        with RefreshingTokenProvider(slow_source, cold_wait=10) as provider:
            thread = threading.Thread(target=run_python_then_release)
            thread.start()
            self.assertEqual(provider.token(), 'slow')
            thread.join()

    def test_the_source_is_released_with_the_provider(self):
        before = _client._debug_token_callbacks_ids()
        source, _ = _counting_source()
        watch = weakref.ref(source)
        provider = RefreshingTokenProvider(source)
        registered = _client._debug_token_callbacks_ids() - before
        self.assertEqual(len(registered), 1)
        del source
        self.assertIsNotNone(watch())
        provider.close()
        del provider
        _collect_until(lambda: watch() is None and not (
            registered & _client._debug_token_callbacks_ids()))

    def test_owning_source_cycles_are_collected_even_without_close(self):
        class Credentials:
            def __init__(self):
                self.tokens = RefreshingTokenProvider(self.fetch_token)

            def fetch_token(self):
                return ExpiringToken.expires_in('t', 3600)

        for close in (False, True):
            with self.subTest(close=close):
                before = _client._debug_token_callbacks_ids()
                owner = Credentials()
                self.assertTrue(owner.tokens.await_ready(10))
                registered = _client._debug_token_callbacks_ids() - before
                self.assertEqual(len(registered), 1)
                if close:
                    owner.tokens.close()
                watch = weakref.ref(owner)
                del owner
                _collect_until(lambda: watch() is None and not (
                    registered & _client._debug_token_callbacks_ids()))

    def test_dispatch_keeps_an_owning_source_alive_during_collection(self):
        started = threading.Event()
        release = threading.Event()

        class Credentials:
            def __init__(self):
                self.tokens = RefreshingTokenProvider(self.fetch_token)

            def fetch_token(self):
                started.set()
                release.wait(10)
                return ExpiringToken.expires_in('t', 3600)

        before = _client._debug_token_callbacks_ids()
        owner = Credentials()
        watch = weakref.ref(owner)
        registered = _client._debug_token_callbacks_ids() - before
        try:
            self.assertTrue(started.wait(5))
            del owner
            gc.collect()
            self.assertIsNotNone(watch(), 'dispatch must retain its callback owner')
        finally:
            release.set()
        _collect_until(lambda: watch() is None and not (
            registered & _client._debug_token_callbacks_ids()))

    def test_far_future_source_results_are_classified_not_broken_snapshots(self):
        token = ExpiringToken('t', 2e9)
        token.expires_at = 1e12  # Mutated instances are validated at fetch too.
        for source in (lambda: ('t', 1e12), lambda: token):
            with self.subTest(source=source):
                with RefreshingTokenProvider(source, cold_wait=0.02) as provider:
                    with self.assertRaises(TokenUnavailableError):
                        provider.token()
                    self.assertFalse(provider.closed)
                    self.assertIn('Python datetime', _last_failure(provider).message)
                self.assertTrue(provider.closed)

    def test_invalid_arguments_are_rejected(self):
        with self.assertRaises(TypeError):
            RefreshingTokenProvider(42)
        with self.assertRaises(ValueError):
            RefreshingTokenProvider(lambda: None, cold_wait=-1)
        with self.assertRaises(ValueError):
            RefreshingTokenProvider(lambda: None, name='  ')
        with self.assertRaises(questdb.QuestDBError) as caught:
            RefreshingTokenProvider(
                lambda: None, backoff_initial=10, backoff_max=1)
        self.assertEqual(
            caught.exception.code, questdb.QuestDBErrorCode.ConfigError)

    def test_unknown_attributes_are_refused(self):
        # The provider has an instance dictionary only for its native handle.
        # A setting written after construction, or a misspelt name, would
        # otherwise be stored and read back while configuring nothing, which
        # Sender and QuestDB refuse for the same reason.
        source, _ = _counting_source()
        with RefreshingTokenProvider(source) as provider:
            for name, value in (('cold_wait', 5), ('refresh_margin', 120),
                                ('nmae', 'tokens'), ('name', 'tokens'),
                                ('token', None)):
                with self.subTest(name=name):
                    with self.assertRaises(AttributeError):
                        setattr(provider, name, value)
                    self.assertNotIn(name, vars(provider))
            self.assertEqual(provider.token(), 'T1')

        class Subclass(RefreshingTokenProvider):
            pass

        with Subclass(source) as subclassed:
            subclassed.extra = 1
            self.assertEqual(subclassed.extra, 1)

    def test_subclasses_get_the_attribute_rules_of_sender_subclasses(self):
        # The provider's own `__setattr__` and `__delattr__` come first in a
        # subclass's MRO, so a mixin's listed after it would silently never
        # run. As for `Sender`, that is refused when the class is defined,
        # and a subclass stores through the generic setter.
        class Plain(RefreshingTokenProvider):
            pass

        self.assertIs(Plain.__setattr__, object.__setattr__)
        self.assertIs(Plain.__delattr__, object.__delattr__)
        calls = []

        class SetMixin:
            def __setattr__(self, name, value):
                calls.append(('set', name))
                super().__setattr__(name, value)

        class DelMixin:
            def __delattr__(self, name):
                calls.append(('del', name))
                super().__delattr__(name)

        for mixin, call in ((SetMixin, ('set', 'extra')),
                            (DelMixin, ('del', 'extra'))):
            with self.subTest(mixin=mixin.__name__):
                for bases in ((RefreshingTokenProvider, mixin),
                              (Plain, mixin)):
                    with self.assertRaisesRegex(
                            TypeError,
                            f'List {mixin.__name__} before '
                            'RefreshingTokenProvider'):
                        type('P', bases, {})
                del calls[:]
                source, _ = _counting_source()
                with type('P', (mixin, RefreshingTokenProvider), {})(
                        source) as provider:
                    provider.extra = 1
                    del provider.extra
                self.assertIn(call, calls)
                self.assertFalse(hasattr(provider, 'extra'))

    def test_the_token_is_never_rendered(self):
        with RefreshingTokenProvider(
                lambda: ExpiringToken.expires_in('SENTINEL-c20', 3600),
                name='c20') as provider:
            self.assertEqual(provider.token(), 'SENTINEL-c20')
            for text in (repr(provider), repr(provider.status)):
                self.assertNotIn('SENTINEL', text)

    def test_protocols(self):
        source, _ = _counting_source()

        class Provider:
            def token(self):
                return 't'

        class Source:
            def fetch_token(self):
                return ('t', 2e9)

        self.assertIsInstance(Provider(), BearerTokenProvider)
        self.assertIsInstance(Source(), TokenSource)


class _RecordingProvider:
    """An application provider that answers "fresh" once told the server
    rejected "stale"."""

    def __init__(self):
        self.rejected = []
        self.calls = 0

    def token(self):
        self.calls += 1
        return 'fresh' if self.rejected else 'stale'

    def on_rejected(self, token, http_status):
        self.rejected.append((token, http_status))


class _RetiredProvider:
    """An application provider that knows retrying can never succeed: the
    counterpart of a Rust provider returning ``InvalidApiCall``."""

    def __init__(self):
        self.calls = 0

    def token(self):
        self.calls += 1
        raise questdb.QuestDBError(
            questdb.QuestDBErrorCode.InvalidApiCall, 'provider retired')


class _WrappedTokens:
    """An application provider of one's own around a refreshing provider: it
    has no ``on_rejected``, so a 401 reaches the refreshing provider only
    through its ``token()``."""

    def __init__(self, tokens):
        self._tokens = tokens

    def token(self):
        return self._tokens.token()


class BearerTokenProviderAttachTest(unittest.TestCase):
    def _send_one_row(self, server, provider, extra=''):
        conf = (
            f'ws::addr=127.0.0.1:{server.port};'
            'reconnect_initial_backoff_millis=1;'
            'reconnect_max_backoff_millis=1;' + extra)
        with questdb.Sender.from_conf(
                conf, bearer_token_provider=provider,
                auto_flush=False) as sender:
            sender.row(
                'events', columns={'value': 42}, at=questdb.ServerTimestamp)
            fsn = sender.flush_and_get_fsn()
            self.assertTrue(sender.await_acked_fsn(fsn, 5000))
        return server.snapshot()['upgrade_authorizations']

    def test_a_refreshing_provider_on_a_sender(self):
        source, _ = _counting_source()
        with RefreshingTokenProvider(source) as provider, \
                QwpAckServer(required_authorization='Bearer T1') as server:
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer T1'])

    def test_a_callable_on_a_sender(self):
        with QwpAckServer(required_authorization='Bearer fixed') as server:
            seen = self._send_one_row(server, lambda: 'fixed')
        self.assertEqual(seen, ['Bearer fixed'])

    def test_an_application_provider_hears_a_401_and_is_retried(self):
        provider = _RecordingProvider()
        with QwpAckServer(required_authorization='Bearer fresh') as server:
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer stale', 'Bearer fresh'])
        self.assertEqual(provider.rejected, [('stale', 401)])

    def test_a_refreshing_provider_refreshes_a_rejected_token(self):
        source, calls = _counting_source()
        with RefreshingTokenProvider(source) as provider, \
                QwpAckServer(required_authorization='Bearer T2') as server:
            self.assertEqual(provider.token(), 'T1')
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer T1', 'Bearer T2'])
        self.assertEqual(len(calls), 2)

    # How an application wraps a refreshing provider in a provider of its own.
    # None of these has an `on_rejected` that forwards the rejection.
    _WRAPPINGS = (
        ('lambda', lambda tokens: lambda: tokens.token()),
        ('bound method', lambda tokens: tokens.token),
        ('object', _WrappedTokens),
    )

    def test_a_wrapped_refreshing_provider_refreshes_a_rejected_token(self):
        # Wrapped, the provider never hears `on_rejected`; it used to hand
        # the rejected token straight back, so the 401 stood until the
        # scheduled refresh. Its token() now refreshes early when the calling
        # thread is replacing a token a server rejected with 401.
        for name, wrap in self._WRAPPINGS:
            with self.subTest(wrapping=name):
                source, calls = _counting_source()
                with RefreshingTokenProvider(source) as tokens, \
                        QwpAckServer(
                            required_authorization='Bearer T2') as server:
                    self.assertEqual(tokens.token(), 'T1')
                    seen = self._send_one_row(server, wrap(tokens))
                self.assertEqual(seen, ['Bearer T1', 'Bearer T2'])
                self.assertEqual(len(calls), 2)

    def test_a_wrapped_refreshing_provider_refreshes_on_an_http_401(self):
        # ILP/HTTP pulls the token on the flushing thread, and on a 401
        # pulls it again there, once.
        for name, wrap in self._WRAPPINGS:
            with self.subTest(wrapping=name):
                source, calls = _counting_source()
                with RefreshingTokenProvider(source) as tokens, \
                        HttpServer() as server:
                    self.assertEqual(tokens.token(), 'T1')
                    # A body, so the client need not wait for the kept-alive
                    # connection to close to know where the 401 ends.
                    server.responses.extend([
                        (0, 401, 'text/plain', b'Unauthorized'),
                        (0, 204, None, None)])
                    sender = questdb.Sender(
                        questdb.Protocol.Http, '127.0.0.1', server.port,
                        bearer_token_provider=wrap(tokens),
                        auto_flush=False, retry_timeout=1000,
                        protocol_version=2)
                    sender.establish()
                    try:
                        sender.row(
                            't', columns={'v': 1},
                            at=questdb.ServerTimestamp)
                        sender.flush()
                    finally:
                        sender.close(flush=False)
                    seen = [
                        value for headers in server.headers
                        for key, value in headers.items()
                        if key.lower() == 'authorization']
                self.assertEqual(seen, ['Bearer T1', 'Bearer T2'])
                self.assertEqual(len(calls), 2)

    def test_a_pool_shares_the_provider(self):
        source, calls = _counting_source()
        with RefreshingTokenProvider(source) as provider, \
                QwpAckServer(required_authorization='Bearer T1') as server:
            with questdb.connect(
                    f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;',
                    bearer_token_provider=provider) as db:
                with db.sender() as sender:
                    sender.row(
                        'events', columns={'value': 1},
                        at=questdb.ServerTimestamp)
                    sender.flush()
            seen = server.snapshot()['upgrade_authorizations']
        self.assertTrue(seen)
        self.assertTrue(all(auth == 'Bearer T1' for auth in seen), seen)
        self.assertEqual(len(calls), 1)

    def test_a_subclass_overriding_token_is_called_by_its_clients(self):
        # The override runs where Python calls `token()` -- `headers()`, the
        # PG-wire adapters, `bearer_token_provider=tokens.token` -- so clients
        # must call it too, not read the native cache past it.
        class Prefixed(RefreshingTokenProvider):
            def token(self):
                return 'P-' + super().token()

        class Plain(RefreshingTokenProvider):
            pass

        source, _ = _counting_source()
        with Prefixed(source) as provider, \
                QwpAckServer(required_authorization='Bearer P-T1') as server:
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer P-T1'])

        source, _ = _counting_source()
        with Plain(source) as provider, \
                QwpAckServer(required_authorization='Bearer I-T1') as server:
            provider.token = (
                lambda: 'I-' + RefreshingTokenProvider.token(provider))
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer I-T1'])

        source, _ = _counting_source()
        with Prefixed(source) as provider, \
                QwpAckServer(required_authorization='Bearer P-T1') as server:
            with questdb.connect(
                    f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;',
                    bearer_token_provider=provider) as db:
                with db.sender() as sender:
                    sender.row(
                        'events', columns={'value': 1},
                        at=questdb.ServerTimestamp)
                    sender.flush()
            seen = server.snapshot()['upgrade_authorizations']
        self.assertTrue(seen)
        self.assertTrue(all(auth == 'Bearer P-T1' for auth in seen), seen)

    def test_a_subclass_overriding_on_rejected_hears_a_401(self):
        rejected = []

        class Listening(RefreshingTokenProvider):
            def on_rejected(self, token, http_status=401):
                rejected.append((token, http_status))
                super().on_rejected(token, http_status)

        source, calls = _counting_source()
        with Listening(source) as provider, \
                QwpAckServer(required_authorization='Bearer T2') as server:
            self.assertEqual(provider.token(), 'T1')
            seen = self._send_one_row(server, provider)
        self.assertEqual(seen, ['Bearer T1', 'Bearer T2'])
        self.assertEqual(rejected, [('T1', 401)])
        self.assertEqual(len(calls), 2)

    def test_a_subclass_without_overrides_is_read_from_its_native_cache(self):
        # Only an override puts Python on the token path. Without one, the
        # native provider is attached as for the base class, with no
        # application-provider wrapper registered for it.
        class Named(RefreshingTokenProvider):
            pass

        class Overriding(RefreshingTokenProvider):
            def token(self):
                return super().token()

        for cls, wrappers in ((RefreshingTokenProvider, 0), (Named, 0),
                              (Overriding, 1)):
            with self.subTest(provider=cls.__name__):
                source, _ = _counting_source()
                with cls(source) as provider:
                    before = _client._debug_token_callbacks_ids()
                    sender = questdb.Sender(
                        questdb.Protocol.Http, '127.0.0.1', 9000,
                        bearer_token_provider=provider)
                    try:
                        added = (
                            _client._debug_token_callbacks_ids() - before)
                    finally:
                        sender.close(flush=False)
                self.assertEqual(len(added), wrappers)

    def _assert_closing_stops_a_background_connect(
            self, provider, attached, code, calls=None):
        """Attach `attached` to a sender whose initial connect runs in the
        background, close `provider`, and check the sender stops with
        `code`. `calls`, when given, is cleared once `provider` is closed."""
        with QwpAckServer() as server:
            before = _client._debug_token_callbacks_ids()
            sender = questdb.Sender.from_conf(
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=async;'
                'reconnect_initial_backoff_millis=5;'
                'reconnect_max_backoff_millis=5;'
                'close_flush_timeout_millis=0;',
                bearer_token_provider=attached, auto_flush=False)
            provider.close()
            if calls is not None:
                del calls[:]
            deadline = time.monotonic() + 10.0
            # The code and message only: an exception kept here would
            # hold this frame, and the provider, in a reference cycle.
            failure = None
            try:
                # Its background connect pulls the first token.
                sender.establish()
                while failure is None and time.monotonic() < deadline:
                    try:
                        sender.row(
                            't', columns={'v': 1},
                            at=questdb.ServerTimestamp)
                        sender.flush()
                    except questdb.QuestDBError as exc:
                        failure = (exc.code, str(exc))
                    time.sleep(0.005)
            finally:
                sender.close(flush=False)
            self.assertIsNotNone(
                failure, 'the background connect never stopped')
            self.assertIs(failure[0], code)
            self.assertIn('is closed', failure[1])
            self.assertEqual(
                server.snapshot()['upgrade_authorizations'], [])
        # Leave no application-provider wrapper registered for the tests
        # that count registrations.
        _collect_until(
            lambda: _client._debug_token_callbacks_ids() <= before)

    def test_closing_an_overriding_subclass_stops_a_background_connect(self):
        # Attached as an application provider, an overriding subclass would
        # have its failures retried in the background for good. Closed, it
        # must end its clients as the base class does, if as ConfigError.
        calls = []

        class Overriding(RefreshingTokenProvider):
            def token(self):
                calls.append(None)
                return super().token()

        class RejectionOverride(RefreshingTokenProvider):
            def on_rejected(self, token, http_status):
                return super().on_rejected(token, http_status)

        for cls, code in (
                (RefreshingTokenProvider, questdb.QuestDBErrorCode.AuthError),
                (Overriding, questdb.QuestDBErrorCode.ConfigError),
                (RejectionOverride, questdb.QuestDBErrorCode.ConfigError)):
            with self.subTest(provider=cls.__name__):
                source, _ = _counting_source()
                provider = cls(source)
                self._assert_closing_stops_a_background_connect(
                    provider, provider, code, calls)
                self.assertEqual(len(calls), 1 if cls is Overriding else 0)

    def test_closing_a_wrapped_provider_stops_a_background_connect(self):
        # A provider of one's own that calls a refreshing provider, and lets
        # its error escape, ends its clients once that one is closed, as an
        # overriding subclass does. Its failures used to be retried in the
        # background for good.
        for name, wrap in self._WRAPPINGS:
            with self.subTest(wrapping=name):
                source, _ = _counting_source()
                provider = RefreshingTokenProvider(source)
                self._assert_closing_stops_a_background_connect(
                    provider, wrap(provider),
                    questdb.QuestDBErrorCode.ConfigError)

    def test_a_closed_overriding_subclass_is_refused_as_the_base_class_is(self):
        class Overriding(RefreshingTokenProvider):
            def token(self):
                return super().token()

        class RejectionOverride(RefreshingTokenProvider):
            def on_rejected(self, token, http_status):
                return super().on_rejected(token, http_status)

        for cls in (RefreshingTokenProvider, Overriding, RejectionOverride):
            source, _ = _counting_source()
            provider = cls(source)
            provider.close()
            # A method bound to a closed provider is refused as it is.
            for form, attached in (
                    ('provider', provider), ('bound method', provider.token)):
                for attach in (
                        lambda: questdb.Sender(
                            questdb.Protocol.Http, '127.0.0.1', 9000,
                            bearer_token_provider=attached),
                        lambda: questdb.Sender.from_conf(
                            'ws::addr=127.0.0.1:1;lazy_connect=true;',
                            bearer_token_provider=attached),
                        lambda: questdb.connect(
                            'ws::addr=127.0.0.1:1;lazy_connect=true;',
                            bearer_token_provider=attached)):
                    with self.subTest(provider=cls.__name__, form=form):
                        before = _client._debug_token_callbacks_ids()
                        try:
                            attach()
                        except TokenUnavailableError as exc:
                            refused = (exc.code, exc.retryable, str(exc))
                        else:
                            self.fail('a closed provider was attached')
                        self.assertEqual(
                            refused[:2],
                            (questdb.QuestDBErrorCode.AuthError, False))
                        self.assertIn('is closed', refused[2])
                        # No application-provider wrapper was registered.
                        self.assertFalse(
                            _client._debug_token_callbacks_ids() - before)

    def test_closing_a_provider_ends_a_pooled_flush_wait(self):
        # A regression blocks forever in flush(wait=True), so bound the
        # whole operation with a child-process timeout, not a daemon thread
        # whose native wait would also prevent interpreter shutdown. Rows
        # published before the wait are what it blocks on for good; a flush
        # that publishes them itself gives up after its own timeout.
        script = textwrap.dedent('''
            import sys
            import questdb
            from questdb.auth import ExpiringToken, RefreshingTokenProvider

            class Overriding(RefreshingTokenProvider):
                def token(self):
                    return super().token()

            class RejectionOverride(RefreshingTokenProvider):
                def on_rejected(self, token, http_status):
                    return super().on_rejected(token, http_status)

            class Wrapped:
                def __init__(self, tokens):
                    self._tokens = tokens

                def token(self):
                    return self._tokens.token()

            config_error = questdb.QuestDBErrorCode.ConfigError
            for cls, wrapping, code in (
                    (RefreshingTokenProvider, None,
                     questdb.QuestDBErrorCode.AuthError),
                    (Overriding, None, config_error),
                    (RejectionOverride, None, config_error),
                    (RefreshingTokenProvider, 'lambda', config_error),
                    (RefreshingTokenProvider, 'bound method', config_error),
                    (RefreshingTokenProvider, 'object', config_error)):
                for published in (False, True):
                    case = (cls.__name__, wrapping, published)
                    with cls(lambda: ExpiringToken.expires_in('T1', 3600)) as provider:
                        assert provider.await_ready(10)
                        attached = {
                            None: provider,
                            'lambda': lambda: provider.token(),
                            'bound method': provider.token,
                            'object': Wrapped(provider)}[wrapping]
                        with questdb.connect(
                                f'ws::addr=127.0.0.1:{sys.argv[1]};lazy_connect=true;'
                                'auto_flush=off;close_flush_timeout_millis=0;',
                                bearer_token_provider=attached) as db:
                            provider.close()
                            lease = db.sender()
                            try:
                                lease.row('t', columns={'v': 1},
                                          at=questdb.ServerTimestamp)
                                try:
                                    if published:
                                        lease.flush()
                                    lease.flush(wait=True)
                                except questdb.QuestDBError as exc:
                                    assert exc.code is code, (case, exc)
                                    assert 'is closed' in str(exc), (case, exc)
                                else:
                                    raise AssertionError(
                                        f'flush acknowledged unsent rows: {case}')
                            finally:
                                lease.close(flush=False)
        ''')
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        with QwpAckServer() as server:
            result = subprocess.run(
                [sys.executable, '-c', script, str(server.port)], env=env,
                capture_output=True, text=True, timeout=60)
            self.assertEqual(
                result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(server.snapshot()['upgrade_authorizations'], [])

    def test_connect_preserves_provider_error_that_looks_like_duplicate_key(self):
        for pool in ('sender_pool_min', 'query_pool_min'):
            for retryable in (False, True):
                with self.subTest(pool=pool, retryable=retryable):
                    calls = []
                    message = f'provider configuration has duplicate key "{pool}"'

                    def provider():
                        calls.append(1)
                        raise TokenUnavailableError(
                            message, retryable=retryable, retry_after=7)

                    settings = {'sender_pool_min': 0, 'query_pool_min': 0}
                    settings[pool] = 1
                    with QwpAckServer() as server:
                        with self.assertRaises(TokenUnavailableError) as caught:
                            questdb.connect(
                                f'ws::addr=127.0.0.1:{server.port};'
                                'connect_timeout=1000;',
                                bearer_token_provider=provider, **settings)
                    self.assertEqual(caught.exception.retryable, retryable)
                    self.assertEqual(caught.exception.retry_after, 7.0)
                    self.assertIs(
                        caught.exception.code,
                        questdb.QuestDBErrorCode.SocketError)
                    self.assertIn(message, str(caught.exception))
                    self.assertEqual(len(calls), 1)

    def test_a_permanent_failure_ends_a_synchronous_connect(self):
        calls = []

        def provider():
            calls.append(1)
            raise TokenUnavailableError(
                'identity not assigned', retryable=False)

        with QwpAckServer() as server:
            conf = (
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=sync;'
                'reconnect_initial_backoff_millis=10;'
                'reconnect_max_backoff_millis=10;'
                'reconnect_max_duration_millis=2000;')
            started = time.monotonic()
            with self.assertRaises(TokenUnavailableError) as caught:
                # Entering the block establishes the connection.
                with questdb.Sender.from_conf(
                        conf, bearer_token_provider=provider):
                    pass
            self.assertLess(time.monotonic() - started, 1.5)
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(len(calls), 1)

    def test_a_permanent_source_failure_ends_a_synchronous_connect(self):
        # Through a RefreshingTokenProvider it ends the connect when the
        # provider's cold wait does, not at once: the provider retries a
        # failed fetch whatever its classification, and the connect waits up
        # to cold_wait for a retry to succeed. It is still not retried for
        # the connect's whole budget.
        calls = []

        def source():
            calls.append(1)
            raise TokenUnavailableError(
                'identity not assigned', retryable=False)

        with QwpAckServer() as server, RefreshingTokenProvider(
                source, cold_wait=0.5, backoff_initial=0.01,
                backoff_max=0.02) as provider:
            conf = (
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=sync;'
                'reconnect_initial_backoff_millis=10;'
                'reconnect_max_backoff_millis=10;'
                'reconnect_max_duration_millis=10000;')
            started = time.monotonic()
            with self.assertRaises(TokenUnavailableError) as caught:
                # Entering the block establishes the connection.
                with questdb.Sender.from_conf(
                        conf, bearer_token_provider=provider):
                    pass
            elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.4)
        self.assertLess(elapsed, 5)
        self.assertFalse(caught.exception.retryable)
        self.assertIn('identity not assigned', str(caught.exception))
        self.assertGreater(len(calls), 1)

    def test_a_retryable_failure_is_retried_by_a_synchronous_connect(self):
        calls = []

        def provider():
            calls.append(1)
            if len(calls) < 3:
                raise TokenUnavailableError('idp unreachable')
            return 'recovered'

        with QwpAckServer(required_authorization='Bearer recovered') as server:
            conf = (
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=sync;'
                'reconnect_initial_backoff_millis=10;'
                'reconnect_max_backoff_millis=10;'
                'reconnect_max_duration_millis=5000;')
            # Entering the block establishes the connection.
            with questdb.Sender.from_conf(
                    conf, bearer_token_provider=provider, auto_flush=False):
                pass
            seen = server.snapshot()['upgrade_authorizations']
        self.assertEqual(len(calls), 3)
        self.assertEqual(seen, ['Bearer recovered'])

    def test_invalid_api_call_ends_a_synchronous_connect(self):
        # Carried as ConfigError, which no connect retries, however much of
        # its budget remains. It is not a token-unavailable failure.
        provider = _RetiredProvider()
        with QwpAckServer() as server:
            conf = (
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=sync;'
                'reconnect_initial_backoff_millis=10;'
                'reconnect_max_backoff_millis=10;'
                'reconnect_max_duration_millis=2000;')
            started = time.monotonic()
            with self.assertRaises(questdb.QuestDBError) as caught:
                # Entering the block establishes the connection.
                with questdb.Sender.from_conf(
                        conf, bearer_token_provider=provider):
                    pass
            self.assertLess(time.monotonic() - started, 1.5)
        self.assertNotIsInstance(caught.exception, TokenUnavailableError)
        self.assertIs(
            caught.exception.code, questdb.QuestDBErrorCode.ConfigError)
        self.assertIn('provider retired', str(caught.exception))
        self.assertEqual(provider.calls, 1)

    def test_a_client_refusal_escaping_a_provider_is_retried(self):
        # A client refusing a call the provider makes raises InvalidApiCall
        # too. That refusal says nothing about the credential, so it is
        # retried; only the provider's own InvalidApiCall, even one raised
        # from such a refusal, ends the connect.
        idle = questdb.Sender(questdb.Protocol.Http, '127.0.0.1', 9000)
        self.addCleanup(idle.close, False)
        for own, expected_calls in ((False, 2), (True, 1)):
            with self.subTest(own=own):
                calls = []

                def provider():
                    calls.append(None)
                    if len(calls) == 1:
                        try:
                            idle.max_name_len  # not established: refused
                        except questdb.QuestDBError as exc:
                            if own:
                                raise questdb.QuestDBError(
                                    questdb.QuestDBErrorCode.InvalidApiCall,
                                    'provider retired') from exc
                            raise
                    return 'tok'

                with QwpAckServer() as server:
                    conf = (
                        f'ws::addr=127.0.0.1:{server.port};'
                        'initial_connect_retry=sync;'
                        'reconnect_initial_backoff_millis=10;'
                        'reconnect_max_backoff_millis=10;'
                        'reconnect_max_duration_millis=2000;')
                    if own:
                        with self.assertRaises(questdb.QuestDBError) as caught:
                            with questdb.Sender.from_conf(
                                    conf, bearer_token_provider=provider):
                                pass
                        self.assertIs(
                            caught.exception.code,
                            questdb.QuestDBErrorCode.ConfigError)
                    else:
                        with questdb.Sender.from_conf(
                                conf, bearer_token_provider=provider):
                            pass
                self.assertEqual(len(calls), expected_calls)

    def test_only_invalid_api_call_stops_a_background_connect(self):
        def unassigned():
            # Classified permanent, even with the terminal code: still a
            # token-unavailable failure, which background connects retry.
            raise TokenUnavailableError(
                'identity not assigned', retryable=False,
                code=questdb.QuestDBErrorCode.InvalidApiCall)

        for provider, terminal in (
                (_RetiredProvider(), True), (unassigned, False)):
            with self.subTest(terminal=terminal), QwpAckServer() as server:
                sender = questdb.Sender.from_conf(
                    f'ws::addr=127.0.0.1:{server.port};'
                    'initial_connect_retry=async;'
                    'reconnect_initial_backoff_millis=5;'
                    'reconnect_max_backoff_millis=5;'
                    'close_flush_timeout_millis=0;',
                    bearer_token_provider=provider, auto_flush=False)
                # The background connect pulls the token every few
                # milliseconds: a terminal failure must stop it well within
                # the window, and any other must leave the sender accepting
                # rows throughout.
                deadline = time.monotonic() + (10.0 if terminal else 0.5)
                failure = None
                try:
                    sender.establish()
                    while failure is None and time.monotonic() < deadline:
                        try:
                            sender.row(
                                't', columns={'v': 1},
                                at=questdb.ServerTimestamp)
                            sender.flush()
                        except questdb.QuestDBError as exc:
                            failure = exc
                        time.sleep(0.005)
                finally:
                    sender.close(flush=False)
                if terminal:
                    self.assertIsNotNone(
                        failure, 'the background connect never stopped')
                    self.assertIs(
                        failure.code, questdb.QuestDBErrorCode.ConfigError)
                    self.assertIn('provider retired', str(failure))
                    self.assertEqual(provider.calls, 1)
                else:
                    self.assertIsNone(failure)

    def test_invalid_api_call_fails_an_http_flush_at_once(self):
        provider = _RetiredProvider()
        with HttpServer() as server:
            sender = questdb.Sender(
                questdb.Protocol.Http, '127.0.0.1', server.port,
                bearer_token_provider=provider, auto_flush=False,
                retry_timeout=5000, protocol_version=2)
            sender.establish()
            try:
                sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                started = time.monotonic()
                with self.assertRaises(questdb.QuestDBError) as caught:
                    sender.flush()
                self.assertLess(time.monotonic() - started, 2.5)
            finally:
                sender.close(flush=False)
            self.assertEqual(server.requests, [])
        self.assertNotIsInstance(caught.exception, TokenUnavailableError)
        self.assertIs(
            caught.exception.code, questdb.QuestDBErrorCode.ConfigError)
        self.assertIn('provider retired', str(caught.exception))
        self.assertEqual(provider.calls, 1)

    def test_an_http_flush_at_interpreter_exit_still_gets_its_token(self):
        # questdb's atexit hook closes the callback gate before
        # `logging.shutdown()` and any atexit callback registered before
        # `import questdb` run. A flush from either, on the main thread,
        # must still reach the application provider and deliver its rows.
        script = textwrap.dedent('''
            import atexit, logging, sys
            state = {}

            def flush(where):
                sender = state['sender']
                sender.row(
                    'exit', columns={'phase': where},
                    at=questdb.ServerTimestamp)
                sender.flush()
                print('flushed', where, flush=True)

            atexit.register(flush, 'atexit')
            import questdb

            class Handler(logging.Handler):
                def emit(self, record):
                    pass

                def flush(self):
                    if not state.pop('pending_log_flush', False):
                        return
                    flush('logging')

            logging.getLogger('app').addHandler(Handler())
            sender = questdb.Sender(
                questdb.Protocol.Http, '127.0.0.1', int(sys.argv[1]),
                bearer_token_provider=lambda: 'exit-token',
                auto_flush=False, retry_timeout=1000, protocol_version=2)
            sender.establish()
            state['sender'] = sender
            state['pending_log_flush'] = True
        ''')
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        with HttpServer() as server:
            result = subprocess.run(
                [sys.executable, '-c', script, str(server.port)], env=env,
                capture_output=True, text=True, timeout=60)
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn('flushed logging', result.stdout, output)
        self.assertIn('flushed atexit', result.stdout, output)
        self.assertEqual(len(server.requests), 2, server.requests)
        body = b''.join(server.requests)
        self.assertIn(b'logging', body)
        self.assertIn(b'atexit', body)
        seen = [
            value for headers in server.headers
            for key, value in headers.items()
            if key.lower() == 'authorization']
        self.assertEqual(seen, ['Bearer exit-token'] * 2)

    def test_invalid_api_call_stops_a_pool_and_is_narrated(self):
        provider = _RetiredProvider()
        with QwpAckServer() as server:
            # An eager connect fails at once.
            with self.assertRaises(questdb.QuestDBError) as caught:
                questdb.connect(
                    f'ws::addr=127.0.0.1:{server.port};',
                    bearer_token_provider=provider)
            self.assertIs(
                caught.exception.code, questdb.QuestDBErrorCode.ConfigError)
            self.assertIn('provider retired', str(caught.exception))

            provider = _RetiredProvider()
            events = []
            with questdb.connect(
                    f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;'
                    'reconnect_initial_backoff_millis=10;'
                    'reconnect_max_backoff_millis=10;',
                    bearer_token_provider=provider,
                    connection_listener=events.append,
                    connection_event_inbox_capacity=32) as db:
                sender = db.sender()
                try:
                    _await(lambda: events, timeout=5)
                    # A runner that kept retrying at the 10 ms backoff would
                    # narrate more events, and pull more tokens, meanwhile.
                    time.sleep(0.5)
                    self.assertEqual(
                        [event.kind for event in events],
                        [questdb.ConnectionEventKind.CredentialUnavailable])
                    event = events[0]
                    self.assertIs(
                        event.cause_code, questdb.QuestDBErrorCode.ConfigError)
                    self.assertIn('provider retired', event.cause_msg)
                    self.assertIsNone(event.host)
                    self.assertEqual(provider.calls, 1)
                    with self.assertRaises(questdb.QuestDBError) as caught:
                        sender.row(
                            't', columns={'v': 1},
                            at=questdb.ServerTimestamp)
                        sender.flush()
                    self.assertIs(
                        caught.exception.code,
                        questdb.QuestDBErrorCode.ConfigError)
                finally:
                    sender.close(flush=False)
                with self.assertRaises(questdb.QuestDBError) as caught:
                    db.query('select 1')
                self.assertIs(
                    caught.exception.code, questdb.QuestDBErrorCode.ConfigError)
            self.assertEqual(server.accept_count, 0)

    def test_http_callback_interrupt_is_delivered_once_after_sending(self):
        # Use a subprocess so a deferred pending-call interrupt cannot escape
        # into the test runner if the callback delivery regresses.
        script = textwrap.dedent('''
            import signal
            import os
            import questdb
            from questdb import _client
            from questdb.auth import TokenUnavailableError
            from mock_server import HttpServer
            _client._debug_oidc_fail_pending_calls(
                int(os.environ['QDB_TEST_PENDING_FAILURES']))
            for kind in ('interrupt', 'deadline', 'classified_deadline', 'rejected'):
                if 'deadline' in kind and not hasattr(signal, 'SIGALRM'):
                    continue
                calls = []
                rejected = []
                def alarm(signum, frame):
                    # Classification must use the pre-callback snapshot, not
                    # only handlers that remain registered after the raise.
                    signal.signal(signal.SIGALRM, signal.SIG_IGN)
                    if kind == 'classified_deadline':
                        raise TokenUnavailableError('signal deadline', retryable=False)
                    raise TimeoutError('signal deadline')
                class Provider:
                    def token(self):
                        calls.append(1)
                        if len(calls) == 1:
                            if kind == 'interrupt':
                                raise KeyboardInterrupt()
                            if 'deadline' in kind:
                                signal.raise_signal(signal.SIGALRM)
                        return 'fresh' if rejected else 'stale'
                    def on_rejected(self, token, status):
                        rejected.append((token, status))
                        raise KeyboardInterrupt()
                if 'deadline' in kind:
                    signal.signal(signal.SIGALRM, alarm)
                with HttpServer() as server:
                    if kind == 'rejected':
                        server.responses.extend([(0, 401, None, None),
                                                 (0, 204, None, None)])
                    sender = questdb.Sender(
                        questdb.Protocol.Http, '127.0.0.1', server.port,
                        bearer_token_provider=Provider(), auto_flush=False,
                        retry_timeout=1000, protocol_version=2)
                    sender.establish()
                    sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                    expected = (TokenUnavailableError if kind == 'classified_deadline'
                                else TimeoutError if kind == 'deadline'
                                else KeyboardInterrupt)
                    try:
                        try:
                            sender.flush()
                        except expected:
                            pass
                        else:
                            raise AssertionError('signal was swallowed')
                        assert len(calls) == 2, (kind, calls)
                        assert len(server.requests) == (2 if kind == 'rejected' else 1)
                        assert len(sender) == 0
                        # Pending delivery has completed, not merely moved to
                        # the next token invocation or client call.
                        sender.flush()
                    finally:
                        sender.close(flush=False)
        ''')
        self._run_with_pending_call_failures(script)

    @unittest.skipUnless(hasattr(signal, 'setitimer'), 'requires setitimer')
    def test_a_signal_while_a_provider_failure_is_classified_reaches_the_caller(
            self):
        # Classifying a provider's failure runs Python: the failure's text,
        # and the signal-handler test, which calls into the `signal` module.
        # A signal handled there raised inside the classification, which
        # dropped its exception: a deadline that fired while a failing
        # provider was examined never reached the flushing caller.
        script = textwrap.dedent('''
            import os
            import signal
            import zlib
            import questdb
            from questdb import _client
            from mock_server import HttpServer
            _client._debug_oidc_fail_pending_calls(
                int(os.environ['QDB_TEST_PENDING_FAILURES']))
            def deadline(signum, frame):
                signal.signal(signal.SIGALRM, signal.SIG_IGN)
                raise TimeoutError('signal deadline')
            # A C call that outlasts a 1 ms timer and then fails, so the
            # signal is first handled once the binding examines the failure.
            corrupt = zlib.compress(bytes(64 << 20))
            corrupt = corrupt[:-4] + bytes(4)
            class Failure(Exception):
                def __str__(self):
                    signal.raise_signal(signal.SIGALRM)
                    return 'provider failed'
            for kind in ('token', 'on_rejected'):
                calls = []
                class Provider:
                    def token(self):
                        calls.append(1)
                        if kind == 'token' and len(calls) == 1:
                            raise Failure()
                        return 'fresh' if len(calls) > 1 else 'stale'
                    def on_rejected(self, token, status):
                        signal.setitimer(signal.ITIMER_REAL, 0.001)
                        zlib.decompress(corrupt)
                signal.signal(signal.SIGALRM, deadline)
                with HttpServer() as server:
                    if kind == 'on_rejected':
                        server.responses.append(
                            (0, 401, 'text/plain', b'Unauthorized'))
                    sender = questdb.Sender(
                        questdb.Protocol.Http, '127.0.0.1', server.port,
                        bearer_token_provider=Provider(), auto_flush=False,
                        retry_timeout=1000, protocol_version=2)
                    sender.establish()
                    sender.row('t', columns={'v': 1},
                               at=questdb.ServerTimestamp)
                    try:
                        try:
                            sender.flush()
                        except TimeoutError:
                            pass
                        else:
                            raise AssertionError(
                                f'{kind}: the signal was swallowed')
                    finally:
                        sender.close(flush=False)
        ''')
        self._run_with_pending_call_failures(script)

    def test_an_unprintable_provider_failure_stays_in_its_call(self):
        # Classifying a failure formats it. A provider failure whose
        # `__str__` raises interrupted nothing, so that error is the
        # callback's own. It was parked as a signal's, though: the flush
        # reported the callback as interrupted, and the error was raised
        # again on the main thread once the caller had handled the flush's.
        script = textwrap.dedent('''
            import os
            import questdb
            from questdb import _client
            from questdb.auth import TokenUnavailableError
            from mock_server import HttpServer
            _client._debug_oidc_fail_pending_calls(
                int(os.environ['QDB_TEST_PENDING_FAILURES']))
            class Unprintable(Exception):
                response = None  # what an unreachable identity provider sent
                def __str__(self):
                    return f'HTTP {self.response.status_code}'
            class Provider:
                def token(self):
                    raise Unprintable()
            with HttpServer() as server:
                sender = questdb.Sender(
                    questdb.Protocol.Http, '127.0.0.1', server.port,
                    bearer_token_provider=Provider(), auto_flush=False,
                    retry_timeout=0, protocol_version=2)
                try:
                    sender.establish()
                    for attempt in range(2):
                        sender.row('t', columns={'v': attempt},
                                   at=questdb.ServerTimestamp)
                        try:
                            sender.flush()
                        except TokenUnavailableError as exc:
                            assert 'the token callback failed' in str(exc), exc
                        else:
                            raise AssertionError('the flush succeeded')
                        # Bytecode boundaries, where a parked exception is
                        # raised.
                        for _ in range(1000):
                            pass
                    assert not server.requests, server.requests
                finally:
                    sender.close(flush=False)
        ''')
        self._run_with_pending_call_failures(script)

    def test_http_callback_interrupt_with_a_failing_write_clears_the_buffer(self):
        # A parked interrupt is re-raised while the flush error is converted
        # when its pending call cannot be queued: always on PyPy, on CPython
        # with a full queue. The failed flush must still clear its rows.
        script = textwrap.dedent('''
            import os
            import questdb
            from questdb import _client
            from mock_server import HttpServer
            _client._debug_oidc_fail_pending_calls(
                int(os.environ['QDB_TEST_PENDING_FAILURES']))
            calls = []
            class Provider:
                def token(self):
                    calls.append(1)
                    if len(calls) == 1:
                        raise KeyboardInterrupt()
                    return 'tok'
            with HttpServer() as server:
                server.responses.append((0, 400, 'text/plain', b'rejected'))
                sender = questdb.Sender(
                    questdb.Protocol.Http, '127.0.0.1', server.port,
                    bearer_token_provider=Provider(), auto_flush=False,
                    retry_timeout=1000, protocol_version=2)
                sender.establish()
                sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                raised = []
                try:
                    try:
                        sender.flush()
                    except BaseException as exc:
                        raised.append(exc)
                    # Where a queued interrupt arrives instead.
                    for _ in range(3):
                        pass
                except KeyboardInterrupt as exc:
                    raised.append(exc)
                try:
                    assert any(isinstance(exc, KeyboardInterrupt)
                               for exc in raised), raised
                    assert len(server.requests) == 1, server.requests
                    assert len(sender) == 0, (raised, len(sender))
                finally:
                    sender.close(flush=False)
        ''')
        self._run_with_pending_call_failures(script)

    # A child runs in well under a second; the budget only bounds a hung one.
    # A loaded Windows CI agent has run a child that needs 0.3 s past 20 s.
    _PENDING_CALL_CHILD_TIMEOUT = 120

    def _run_with_pending_call_failures(self, script):
        """Run `script` in a child interpreter, once with pending calls
        queued normally and once with every registration failing."""
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join((
            str(Path(questdb.__file__).resolve().parent.parent),
            str(Path(__file__).resolve().parent), env.get('PYTHONPATH', '')))
        timeout = self._PENDING_CALL_CHILD_TIMEOUT
        for pending_failures in (0, 64):
            with self.subTest(pending_failures=pending_failures):
                env['QDB_TEST_PENDING_FAILURES'] = str(pending_failures)
                # A hung child dumps every thread's stack and exits before
                # it would be killed, so the failure shows where it hung.
                watchdog = (
                    'import faulthandler, time; '
                    'faulthandler.dump_traceback_later(max(1.0, '
                    f'{time.time() + timeout - 15!r} - time.time()), '
                    'exit=True)\n')
                try:
                    result = subprocess.run(
                        [sys.executable, '-X', 'faulthandler', '-c',
                         watchdog + script],
                        env=env, capture_output=True, text=True,
                        timeout=timeout)
                except subprocess.TimeoutExpired as exc:
                    self.fail(
                        f'child timed out after {exc.timeout} s: '
                        f'{exc.stdout!r} {exc.stderr!r}')
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_failing_on_rejected_lookup_is_ignored(self):
        # Looking `on_rejected` up can itself raise. That failure is ignored
        # like one from the call, not reported as an internal error.
        class Provider:
            calls = 0

            def token(self):
                Provider.calls += 1
                return 'stale' if Provider.calls == 1 else 'fresh'

            @property
            def on_rejected(self):
                raise RuntimeError('on_rejected is unavailable')

        unraisable = []
        previous_hook = sys.unraisablehook
        sys.unraisablehook = unraisable.append
        try:
            with HttpServer() as server:
                server.responses.extend(
                    [(0, 401, None, None), (0, 204, None, None)])
                sender = questdb.Sender(
                    questdb.Protocol.Http, '127.0.0.1', server.port,
                    bearer_token_provider=Provider(), auto_flush=False,
                    retry_timeout=1000, protocol_version=2)
                try:
                    sender.establish()
                    sender.row(
                        't', columns={'v': 1}, at=questdb.ServerTimestamp)
                    sender.flush()
                finally:
                    sender.close(flush=False)
                self.assertEqual(len(server.requests), 2)
        finally:
            sys.unraisablehook = previous_hook
        self.assertEqual(
            [(u.exc_type, str(u.exc_value)) for u in unraisable], [])

    # A lease whose provider keeps failing fills store-and-forward, and the
    # publish that then waits out `sf_append_deadline_millis` fails `row()`.
    # The provider fails before anything is dialled.
    _OUTAGE_CONF = (
        'ws::addr=127.0.0.1:1;lazy_connect=true;'
        'reconnect_initial_backoff_millis=10;'
        'reconnect_max_backoff_millis=50;'
        'sf_max_segment_bytes=65536;sf_max_total_bytes=131072;'
        'sf_append_deadline_millis=300;'
        'auto_flush_rows=1;auto_flush_bytes=off;auto_flush_interval=off;')

    def _row_until_refused(self, provider, before_rows=None):
        db = questdb.connect(self._OUTAGE_CONF, bearer_token_provider=provider)
        try:
            if before_rows is not None:
                before_rows()
            lease = db.sender()
            try:
                for index in range(10_000):
                    try:
                        lease.row(
                            't', columns={'v': index, 's': 'x' * 200},
                            at=questdb.ServerTimestamp)
                    except questdb.QuestDBError as exc:
                        return exc
                self.fail('row() never reported the failing provider')
            finally:
                lease.close(flush=False)
        finally:
            db.close()

    def test_row_reports_a_provider_outage_with_its_own_class(self):
        # `row()` rewords the publish failure it raises. Rebuilt through
        # QuestDBError's positional signature, a TokenUnavailableError
        # raised TypeError instead, which `except QuestDBError` misses.
        def outage():
            raise TokenUnavailableError('IdP unavailable', retryable=True)

        exc = self._row_until_refused(outage)
        self.assertIsInstance(exc, TokenUnavailableError)
        self.assertTrue(exc.retryable)
        self.assertIs(exc.code, questdb.QuestDBErrorCode.SocketError)
        self.assertTrue(
            str(exc).startswith('The row was not added. '), str(exc))
        self.assertIsInstance(exc.__cause__, TokenUnavailableError)

    def test_row_reports_a_closed_refreshing_provider_with_its_own_class(self):
        source, _ = _counting_source()
        provider = RefreshingTokenProvider(source)
        self.assertTrue(provider.await_ready(10))
        exc = self._row_until_refused(provider, before_rows=provider.close)
        self.assertIsInstance(exc, TokenUnavailableError)
        self.assertIs(exc.code, questdb.QuestDBErrorCode.AuthError)
        self.assertTrue(
            str(exc).startswith('The row was not added. '), str(exc))

    def test_row_reports_a_closed_overriding_subclass(self):
        # Attached as an application provider, yet stopped by its close().
        class Overriding(RefreshingTokenProvider):
            def token(self):
                return super().token()

        source, _ = _counting_source()
        provider = Overriding(source)
        self.assertTrue(provider.await_ready(10))
        exc = self._row_until_refused(provider, before_rows=provider.close)
        self.assertIs(exc.code, questdb.QuestDBErrorCode.ConfigError)
        self.assertIn('is closed', str(exc))
        self.assertTrue(
            str(exc).startswith('The row was not added. '), str(exc))

    def test_shared_application_provider_has_one_native_identity(self):
        class Provider:
            # Neither hashing nor equality is needed for identity sharing.
            __hash__ = None

            def __eq__(self, other):
                raise AssertionError('providers must not be compared')

            def token(self):
                return 'valid'

        for bound_method in (False, True):
            with self.subTest(bound_method=bound_method):
                provider = Provider()
                before = _client._debug_token_callbacks_ids()
                first = questdb.Sender.from_conf(
                    'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                    bearer_token_provider=provider.token if bound_method else provider)
                second = questdb.connect(
                    'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                    bearer_token_provider=provider.token if bound_method else provider)
                try:
                    registered = _client._debug_token_callbacks_ids() - before
                    self.assertEqual(len(registered), 1)
                    first.close(flush=False)
                    self.assertTrue(registered <= _client._debug_token_callbacks_ids())
                finally:
                    first.close(flush=False)
                    second.close()
                _collect_until(lambda: not (
                    registered & _client._debug_token_callbacks_ids()))

    def test_concurrent_provider_attachments_publish_one_holder(self):
        barrier = threading.Barrier(2, timeout=5)
        clients = []
        errors = []

        class Provider:
            @property
            def token(self):
                # Both constructors must be able to inspect the application
                # target without holding the callback-registry lock.
                barrier.wait()
                return lambda: 'valid'

        provider = Provider()
        before = _client._debug_token_callbacks_ids()

        def attach():
            try:
                clients.append(questdb.Sender.from_conf(
                    'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                    bearer_token_provider=provider))
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=attach) for _ in range(2)]
        try:
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(10)
                self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])
            _collect_until(lambda: len(_client._debug_token_callbacks_ids() - before) == 1)
        finally:
            for client in clients:
                client.close(flush=False)
        # A subset: on PyPy, `before` can hold an earlier test's uncollected
        # entries, and the collection here frees those too.
        _collect_until(lambda: _client._debug_token_callbacks_ids() <= before)

    def test_conflicts_are_rejected(self):
        provider = lambda: 't'
        with self.assertRaises(questdb.QuestDBError) as caught:
            questdb.Sender.from_conf(
                'ws::addr=127.0.0.1:9000;token=static;',
                bearer_token_provider=provider)
        self.assertIn('"token"', str(caught.exception))
        with self.assertRaises(questdb.QuestDBError):
            questdb.connect(
                'ws::addr=127.0.0.1:9000;username=u;password=p;'
                'lazy_connect=true;',
                bearer_token_provider=provider)
        with self.assertRaises(TypeError):
            questdb.Sender.from_conf(
                'ws::addr=127.0.0.1:9000;', bearer_token_provider=42)

    def test_the_reserved_connect_string_keys_are_rejected(self):
        for conf in (
                'http::addr=127.0.0.1:9000;token_provider=azure;',
                'ws::addr=127.0.0.1:9000;azure_resource=api://questdb;',
                'wss::addr=127.0.0.1:9000;azure_credential=default;'):
            with self.subTest(conf=conf):
                with self.assertRaises(questdb.QuestDBError) as caught:
                    questdb.Sender.from_conf(conf)
                self.assertEqual(
                    caught.exception.code,
                    questdb.QuestDBErrorCode.ConfigError)
                self.assertIn('bearer_token_provider', str(caught.exception))
        # The pool names the Python argument as Sender.from_conf does, not the
        # C, C++ and Rust APIs native's message lists.
        conf = ('ws::addr=127.0.0.1:9000;lazy_connect=true;'
                'token_provider=azure;')
        with self.assertRaises(questdb.QuestDBError) as from_sender:
            questdb.Sender.from_conf(conf)
        for name, connect in (
                ('connect', lambda: questdb.connect(conf)),
                ('connect kwarg', lambda: questdb.connect(
                    host='127.0.0.1', port=9000, lazy_connect=True,
                    token_provider='azure')),
                ('QuestDB.from_conf', lambda: questdb.QuestDB.from_conf(conf))):
            with self.subTest(entry_point=name):
                with self.assertRaises(questdb.QuestDBError) as caught:
                    connect()
                self.assertEqual(
                    caught.exception.code,
                    questdb.QuestDBErrorCode.ConfigError)
                self.assertEqual(
                    str(caught.exception), str(from_sender.exception))

    def test_the_holder_lives_with_the_sender(self):
        class Provider:
            def __call__(self):
                return 'fixed'

        before = _client._debug_token_callbacks_ids()
        provider = Provider()
        watch = weakref.ref(provider)
        with QwpAckServer(required_authorization='Bearer fixed') as server:
            sender = questdb.Sender.from_conf(
                f'ws::addr=127.0.0.1:{server.port};',
                bearer_token_provider=provider, auto_flush=False)
            registered = _client._debug_token_callbacks_ids() - before
            self.assertEqual(len(registered), 1)
            del provider
            gc.collect()
            self.assertIsNotNone(watch())
            with sender:
                sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                sender.flush()
            del sender
        _collect_until(lambda: watch() is None and not (
            registered & _client._debug_token_callbacks_ids()))

    def test_closing_a_sender_releases_its_provider_while_still_alive(self):
        class Provider:
            def __call__(self):
                return 'fixed'

        class SenderSubclass(questdb.Sender):
            pass

        # Explicit close must clear the live Python dictionary, including on
        # PyPy and Python subclasses (which need not share the C dict layout).
        for sender_type in (questdb.Sender, SenderSubclass):
            with self.subTest(sender_type=sender_type):
                before = _client._debug_token_callbacks_ids()
                provider = Provider()
                watch = weakref.ref(provider)
                sender = sender_type(
                    questdb.Protocol.Ws, '127.0.0.1', 9000,
                    bearer_token_provider=provider)
                self.assertIsInstance(sender, sender_type)
                registered = _client._debug_token_callbacks_ids() - before
                self.assertEqual(len(registered), 1)
                del provider
                gc.collect()
                self.assertIsNotNone(watch())
                sender.close(flush=False)
                sender.close(flush=False)
                _collect_until(lambda: watch() is None and not (
                    registered & _client._debug_token_callbacks_ids()))

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_a_ws_dataframe_keeps_its_provider_through_a_close_mid_plan(self):
        # The ws route connects with its own clone of the sender's options, so
        # a close() from Python its plan build runs does not stop it (see
        # `Sender.dataframe/ws-plan` in reentrancy_matrix.py). The clone still
        # calls the provider.
        class SenderSubclass(questdb.Sender):
            pass

        for sender_type in (questdb.Sender, SenderSubclass):
            with self.subTest(sender_type=sender_type):
                with QwpAckServer(
                        required_authorization='Bearer fixed') as server:
                    sender = sender_type(
                        questdb.Protocol.Ws, '127.0.0.1', server.port,
                        bearer_token_provider=lambda: 'fixed')

                    class ClosingFrame(pd.DataFrame):
                        fired = False

                        @property
                        def attrs(self):
                            if not ClosingFrame.fired:
                                ClosingFrame.fired = True
                                sender.close(flush=False)
                                # PyPy frees a released holder only when
                                # it is collected.
                                gc.collect()
                            return {}

                        @attrs.setter
                        def attrs(self, value):
                            pass

                    try:
                        sender.dataframe(
                            ClosingFrame({
                                'v': [1, 2],
                                'ts': pd.to_datetime([0, 1], unit='s')}),
                            table_name='t', at='ts')
                    finally:
                        sender.close(flush=False)
                    stats = server.snapshot_when_closed()
                self.assertTrue(ClosingFrame.fired)
                self.assertEqual(
                    stats['upgrade_authorizations'], ['Bearer fixed'])
                self.assertGreater(stats['qwp1_frames'], 0)

    def test_sender_finalization_does_not_emit_unraisable_errors(self):
        # Ordinary attribute access in __dealloc__ tries to resurrect a dying
        # PyPy cpyext wrapper. The process can exit successfully while printing
        # an ignored exception, so check stderr as well as the exit status.
        script = textwrap.dedent('''
            import gc, sys
            import questdb
            from questdb import _client
            print('__QDB_BEGIN_FINALIZATION__', file=sys.stderr, flush=True)
            class SenderSubclass(questdb.Sender):
                pass
            for sender_type in (questdb.Sender, SenderSubclass):
                for initialized in (False, True):
                    for clear_dict in (False, True):
                        if initialized:
                            sender = sender_type(
                                questdb.Protocol.Wss, '127.0.0.1', 9000,
                                bearer_token_provider=lambda: 'fixed')
                        else:
                            sender = sender_type.__new__(sender_type)
                        if clear_dict:
                            sender.__dict__.clear()
                        del sender
                        for _ in range(20):
                            gc.collect()
            assert not _client._debug_token_callbacks_ids()
        ''')
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        result = subprocess.run(
            [sys.executable, '-c', script], env=env,
            capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        _, marker, diagnostics = result.stderr.partition(
            '__QDB_BEGIN_FINALIZATION__\n')
        self.assertTrue(marker, result.stderr)
        self.assertEqual(diagnostics, '')

    def test_an_unclosed_provider_client_cycle_is_collected(self):
        # Neither the pool nor the standalone sender may hide this ownership
        # edge in a cpyext field: PyPy would keep the entire cycle alive.
        for factory in (questdb.connect, questdb.Sender.from_conf):
            with self.subTest(factory=factory):
                class Owner:
                    def __init__(self):
                        self.client = factory(
                            'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                            bearer_token_provider=self)

                    def token(self):
                        return 't'

                before = _client._debug_token_callbacks_ids()
                owner = Owner()
                registered = _client._debug_token_callbacks_ids() - before
                self.assertEqual(len(registered), 1)
                watch = weakref.ref(owner)
                del owner
                _collect_until(lambda: watch() is None and not (
                    registered & _client._debug_token_callbacks_ids()))

    def test_closing_a_query_releases_its_provider_while_still_alive(self):
        class Provider:
            def __call__(self):
                return 'valid'

        with EgressFailoverServer() as server:
            before = _client._debug_token_callbacks_ids()
            provider = Provider()
            watch = weakref.ref(provider)
            db = questdb.connect(
                f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;',
                bearer_token_provider=provider)
            result = db.query('select v from t')
            registered = _client._debug_token_callbacks_ids() - before
            self.assertEqual(len(registered), 1)
            db.close()
            del provider, db
            gc.collect()
            self.assertIsNotNone(watch())
            result.close()
            result.close()
            _collect_until(lambda: watch() is None and not (
                registered & _client._debug_token_callbacks_ids()))

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_query_retains_provider_through_failover_after_pool_close(self):
        for refreshing in (False, True):
            with self.subTest(refreshing=refreshing), EgressFailoverServer() as server:
                class Provider:
                    def __call__(self):
                        if refreshing:
                            return ExpiringToken.expires_in('valid', 3600)
                        return 'valid'

                before = _client._debug_token_callbacks_ids()
                source = Provider()
                watch = weakref.ref(source)
                provider = RefreshingTokenProvider(source) if refreshing else source
                db = questdb.connect(
                    f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;'
                    'reconnect_max_duration_millis=1000;',
                    bearer_token_provider=provider)
                result = db.query('select v from t')
                registered = _client._debug_token_callbacks_ids() - before
                self.assertEqual(len(registered), 1)
                del provider, source
                db.close()
                del db
                gc.collect()
                self.assertIsNotNone(watch())
                self.assertTrue(registered <= _client._debug_token_callbacks_ids())
                try:
                    server.release_first.set()
                    self.assertEqual(result.to_pandas()['v'].tolist(), [1, 2, 3])
                    self.assertGreaterEqual(len(server.authorizations), 2)
                    self.assertTrue(all(
                        value == 'Bearer valid' for value in server.authorizations))
                finally:
                    result.close()
                # Closing the reader must release the holder even while the
                # Python result wrapper remains alive.
                _collect_until(lambda: watch() is None and not (
                    registered & _client._debug_token_callbacks_ids()))

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_query_token_failure_is_typed_only_on_python_driven_readers(self):
        # The Arrow C stream carries only an error string, so its consumer
        # raises its own exception type with the provider's message, as
        # docs/token_providers.rst says under "Failures".
        for reader in ('to_arrow', 'arrow_c_stream'):
            with self.subTest(reader=reader), EgressFailoverServer(
                    deliver_first_batch=True) as server:
                outage = threading.Event()

                def provider():
                    if outage.is_set():
                        raise TokenUnavailableError('identity platform down')
                    return 'valid'

                with questdb.connect(
                        f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;'
                        'reconnect_max_duration_millis=1000;',
                        bearer_token_provider=provider) as db:
                    result = db.query('select v from t')
                    try:
                        self.assertTrue(server.first_batch_sent.wait(10))
                        # The reader connection drops after the first batch,
                        # and its reconnect cannot get a token.
                        outage.set()
                        server.release_first.set()
                        with self.assertRaises(Exception) as caught:
                            if reader == 'to_arrow':
                                result.to_arrow()
                            elif hasattr(pa.RecordBatchReader, 'from_stream'):
                                pa.RecordBatchReader.from_stream(
                                    result).read_all()
                            else:  # pyarrow 14
                                pa.RecordBatchReader._import_from_c_capsule(
                                    result.__arrow_c_stream__()).read_all()
                        if reader == 'to_arrow':
                            self.assertIsInstance(
                                caught.exception, TokenUnavailableError)
                        else:
                            self.assertNotIsInstance(
                                caught.exception, questdb.QuestDBError)
                        self.assertIn(
                            'identity platform down', str(caught.exception))
                    finally:
                        result.close()

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_permanent_failure_stops_pandas_dataframe_retries(self):
        self._assert_permanent_dataframe_failure(pd.DataFrame({'v': [1]}))

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_permanent_failure_stops_arrow_dataframe_retries(self):
        self._assert_permanent_dataframe_failure(pa.table({'v': [1]}))

    def _assert_permanent_dataframe_failure(self, frame):
        calls = []

        def provider():
            calls.append(1)
            raise TokenUnavailableError('identity not assigned', retryable=False)

        with questdb.connect(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;'
                'reconnect_max_duration_millis=250;',
                bearer_token_provider=provider) as db:
            with self.assertRaises(TokenUnavailableError) as caught:
                db.dataframe(frame, table_name='t', at=questdb.ServerTimestamp)
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(len(calls), 1)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_an_unusable_token_does_not_spin_dataframe_retries(self):
        # Native refuses an empty or non-printable token before dialling, and
        # a borrow that waits gives up on it at once. dataframe() borrowed
        # again in a tight loop until reconnect_max_duration ran out. A value
        # that is not a str, or a str that is not valid Unicode, is refused
        # by the binding and must end the call at once too.
        for token in ('', 'tok\n', b'tok', 'tok\ud800', 123):
            with self.subTest(token=token):
                calls = []

                def provider():
                    calls.append(1)
                    return token

                with questdb.connect(
                        'ws::addr=127.0.0.1:9000;lazy_connect=true;'
                        'reconnect_max_duration_millis=5000;',
                        bearer_token_provider=provider) as db:
                    started = time.monotonic()
                    with self.assertRaises(questdb.QuestDBError) as caught:
                        db.dataframe(
                            pd.DataFrame({'v': [1]}), table_name='t',
                            at=questdb.ServerTimestamp)
                    elapsed = time.monotonic() - started
                self.assertIn('token provider', str(caught.exception))
                self.assertLessEqual(len(calls), 2)
                self.assertLess(elapsed, 4.0)

    def test_closing_an_oidc_auth_a_provider_calls_ends_its_clients(self):
        # As closing a RefreshingTokenProvider that a provider of one's own
        # calls ends that provider's clients, so does closing an
        # OidcDeviceAuth: reached through `lambda: auth.token()`, its closed
        # failure was retried for good, as if it were transient.
        from questdb.auth import OidcDeviceAuth
        auth = OidcDeviceAuth(
            'questdb',
            device_authorization_endpoint='https://idp.example/device',
            token_endpoint='https://idp.example/token',
            interactive=False,
            open_browser=False)
        auth.close()
        calls = []

        def provider():
            calls.append(1)
            return auth.token()

        started = time.monotonic()
        with self.assertRaises(questdb.QuestDBError) as caught:
            _flush_one_row(questdb.Sender.from_conf(
                'http::addr=127.0.0.1:9000;retry_timeout=5000;'
                'protocol_version=2;auto_flush=off;',
                bearer_token_provider=provider))
        self.assertLess(time.monotonic() - started, 4.0)
        self.assertIs(
            caught.exception.code, questdb.QuestDBErrorCode.ConfigError)
        self.assertIn('is closed', str(caught.exception))
        self.assertEqual(len(calls), 1)

        # A background connect stops at the first failure.
        events = []
        kind = questdb.ConnectionEventKind.CredentialUnavailable
        with QwpAckServer() as server:
            sender = questdb.Sender.from_conf(
                f'ws::addr=127.0.0.1:{server.port};'
                'initial_connect_retry=async;'
                'reconnect_initial_backoff_millis=10;'
                'reconnect_max_backoff_millis=10;',
                bearer_token_provider=provider,
                connection_listener=events.append)
            try:
                sender.establish()
                _await(lambda: any(e.kind is kind for e in events))
                time.sleep(0.3)
            finally:
                sender.close(flush=False)
            self.assertEqual(
                [e.cause_code for e in events if e.kind is kind],
                [questdb.QuestDBErrorCode.ConfigError])
            self.assertEqual(server.snapshot()['upgrade_authorizations'], [])

    def test_a_token_that_is_no_str_fails_at_once_without_leaking_it(self):
        # Refused by the binding, before native sees it, as permanent: a
        # waited-for connect and an ILP/HTTP flush used to retry it as a
        # transient failure for their whole retry budget.
        connects = {
            'waited QWP/WebSocket connect': lambda provider: _establish(
                questdb.Sender.from_conf(
                    'ws::addr=127.0.0.1:9000;initial_connect_retry=sync;'
                    'reconnect_initial_backoff_millis=10;'
                    'reconnect_max_backoff_millis=10;'
                    'reconnect_max_duration_millis=5000;',
                    bearer_token_provider=provider)),
            'ILP/HTTP flush': lambda provider: _flush_one_row(
                questdb.Sender.from_conf(
                    'http::addr=127.0.0.1:9000;retry_timeout=5000;'
                    'protocol_version=2;auto_flush=off;',
                    bearer_token_provider=provider)),
        }
        for token, expected in (
                (b'secret-tok', 'must return a str, not bytes'),
                ('secret-tok\ud800', 'not valid Unicode'),
                (None, 'must return a str, not NoneType')):
            for name, connect in connects.items():
                with self.subTest(token=token, call=name):
                    calls = []

                    def provider():
                        calls.append(1)
                        return token

                    started = time.monotonic()
                    with self.assertRaises(TokenUnavailableError) as caught:
                        connect(provider)
                    elapsed = time.monotonic() - started
                    self.assertFalse(caught.exception.retryable)
                    self.assertIn(expected, str(caught.exception))
                    self.assertNotIn('secret', str(caught.exception))
                    self.assertEqual(len(calls), 1)
                    self.assertLess(elapsed, 4.0)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_a_provider_cannot_drive_its_sender_inside_dataframe(self):
        # An ILP/HTTP flush calls the provider on the flushing thread, inside
        # the native flush. A frame's auto-flush is that same native call, so
        # a provider driving its own sender there nested a flush inside it;
        # outside a frame the same calls were already refused.
        outcomes = []
        state = {}

        def provider():
            sender = state.get('sender')
            if sender is not None:
                for name, action in (
                        ('new_buffer', sender.new_buffer),
                        ('flush', lambda: sender.flush(state['own']))):
                    try:
                        action()
                    except questdb.QuestDBError as exc:
                        outcomes.append((
                            name, exc.code, 'native operation' in str(exc)))
                    else:
                        outcomes.append((name, None, False))
            return 'tok'

        refused = [
            ('new_buffer', questdb.QuestDBErrorCode.InvalidApiCall, True),
            ('flush', questdb.QuestDBErrorCode.InvalidApiCall, True)]
        with HttpServer() as server:
            sender = questdb.Sender(
                questdb.Protocol.Http, '127.0.0.1', server.port,
                bearer_token_provider=provider, protocol_version=2,
                auto_flush_rows=1, auto_flush_bytes=False,
                auto_flush_interval=False)
            sender.establish()
            try:
                state['own'] = sender.new_buffer()
                state['own'].row(
                    'own', columns={'v': 1}, at=questdb.ServerTimestamp)
                for frame in (True, False):
                    with self.subTest(frame=frame):
                        del outcomes[:]
                        state['sender'] = sender
                        try:
                            if frame:
                                sender.dataframe(
                                    pd.DataFrame({'v': [1]}), table_name='t',
                                    at=questdb.ServerTimestamp)
                            else:
                                sender.row(
                                    't', columns={'v': 1},
                                    at=questdb.ServerTimestamp)
                        finally:
                            del state['sender']
                        self.assertEqual(outcomes, refused)
            finally:
                sender.close(flush=False)
            self.assertEqual(server.requests, [b't v=1i\n'] * 2)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_dataframe_auto_flush_preserves_provider_classification(self):
        def provider():
            raise TokenUnavailableError(
                'identity not assigned', retryable=False, retry_after=2.5)

        sender = questdb.Sender(
            questdb.Protocol.Http, '127.0.0.1', 9000,
            bearer_token_provider=provider, protocol_version=2,
            auto_flush_rows=1, auto_flush_bytes=False, auto_flush_interval=False)
        sender.establish()
        try:
            with self.assertRaises(TokenUnavailableError) as caught:
                sender.dataframe(
                    pd.DataFrame({'v': [1]}), table_name='t',
                    at=questdb.ServerTimestamp)
            self.assertFalse(caught.exception.retryable)
            self.assertEqual(caught.exception.retry_after, 2.5)
            self.assertIs(caught.exception.code, questdb.QuestDBErrorCode.SocketError)
            self.assertIn(' - See https://', str(caught.exception))
        finally:
            sender.close(flush=False)

    # The child holds a lease across an indefinite ACK wait while the server
    # closes every session whose token is not "refreshed": the frame is
    # acknowledged only once a reconnect on a native thread gets that token
    # from `Provider.token()`. A regression that blocks the provider on the
    # lease hangs the child, so it runs under a timeout.
    _HELD_LEASE_CHILD_PREAMBLE = textwrap.dedent('''
        import logging, sys, time
        import questdb

        port, action = int(sys.argv[1]), sys.argv[2]
        started = time.monotonic()
        held = {}
        events = []

        def connect(provider, conf=''):
            db = held['db'] = questdb.connect(
                f'ws::addr=127.0.0.1:{port};lazy_connect=true;'
                'sender_pool_min=0;query_pool_min=0;'
                'reconnect_initial_backoff_millis=25;'
                'reconnect_max_backoff_millis=25;'
                'reconnect_max_duration_millis=10000;' + conf,
                bearer_token_provider=provider,
                connection_listener=events.append)
            lease = held['lease'] = db.sender()
            lease.row('events', columns={'value': 42},
                      at=questdb.ServerTimestamp)
            lease.flush(wait=False)
            lease.wait(0)
            return db, lease
    ''')

    def _run_held_lease_child(self, body, action):
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        with QwpAckServer(close_after_upgrade_unless_authorization=(
                'Bearer refreshed')) as server:
            result = subprocess.run(
                [sys.executable, '-c',
                 self._HELD_LEASE_CHILD_PREAMBLE + textwrap.dedent(body),
                 str(server.port), action],
                env=env, capture_output=True, text=True, timeout=60)
            frames = server.snapshot()['binary_frames']
        self.assertEqual(
            result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(frames, 1)
        return result.stdout

    def test_a_provider_cannot_deadlock_a_lease_held_across_an_ack_wait(self):
        # A logging handler the provider triggers used to block forever on
        # the lease, or in a pool close waiting for it: the ACK needed the
        # reconnect, and the reconnect needed the provider to return. It
        # must give up with InvalidApiCall, as an OIDC callback does.
        body = '''
            refused = []

            class Provider:
                def token(self):
                    if time.monotonic() - started < 1.0:
                        return 'stale'
                    logging.getLogger('provider').warning('refreshing')
                    return 'refreshed'

            class TouchPool(logging.Handler):
                def emit(self, record):
                    try:
                        if action == 'len':
                            len(held['lease'])
                        else:
                            held['db'].close()
                    except questdb.QuestDBError as exc:
                        refused.append((exc.code.name, str(exc)))

            logger = logging.getLogger('provider')
            logger.addHandler(TouchPool())
            logger.setLevel(logging.WARNING)
            logger.propagate = False
            db, lease = connect(Provider())
            print('refused:', refused)
            lease.close()
            db.close()
        '''
        for action, refusal in (
                ('len', '__len__() cannot wait for this sender lease '
                        'inside a token-provider callback'),
                ('close', 'QuestDB.close() cannot wait for 1 outstanding '
                          'lease(s) inside a token-provider callback')):
            with self.subTest(action=action):
                output = self._run_held_lease_child(body, action)
                self.assertIn("('InvalidApiCall', ", output)
                self.assertIn(refusal, output)

    def test_a_lease_refusal_escaping_the_provider_stays_retryable(self):
        # An InvalidApiCall from a provider stops its clients for good. The
        # refusal of a lease the provider gave up waiting for must not: that
        # lease is busy, waiting for this very token, not broken.
        body = '''
            escaped = []

            class Provider:
                def token(self):
                    if time.monotonic() - started < 1.0:
                        return 'stale'
                    if not escaped:
                        try:
                            len(held['lease'])
                        except questdb.QuestDBError as exc:
                            escaped.append(exc.code.name)
                            raise
                    return 'refreshed'

            db, lease = connect(Provider())
            kind = questdb.ConnectionEventKind.CredentialUnavailable
            deadline = time.monotonic() + 10
            while (time.monotonic() < deadline
                   and not any(e.kind is kind for e in events)):
                time.sleep(0.01)
            causes = sorted(
                {e.cause_code.name for e in events if e.kind is kind})
            print('escaped:', escaped, 'causes:', causes)
            lease.close()
            db.close()
        '''
        output = self._run_held_lease_child(body, 'escape')
        self.assertIn("escaped: ['InvalidApiCall']", output)
        self.assertIn("causes: ['SocketError']", output)

    def test_a_pool_refusal_escaping_the_provider_stays_retryable(self):
        # The same for a pool at its cap: a provider borrowing from it while
        # the only lease waits for this token gets "Connection pool
        # exhausted", also InvalidApiCall, and the pool is busy, not broken.
        body = '''
            escaped = []

            class Provider:
                def token(self):
                    if time.monotonic() - started < 1.0:
                        return 'stale'
                    if not escaped:
                        try:
                            held['db'].sender()
                        except questdb.QuestDBError as exc:
                            escaped.append(exc.code.name)
                            raise
                    return 'refreshed'

            db, lease = connect(
                Provider(), 'sender_pool_max=1;acquire_timeout_ms=100;')
            kind = questdb.ConnectionEventKind.CredentialUnavailable
            deadline = time.monotonic() + 10
            while (time.monotonic() < deadline
                   and not any(e.kind is kind for e in events)):
                time.sleep(0.01)
            causes = sorted(
                {e.cause_code.name for e in events if e.kind is kind})
            print('escaped:', escaped, 'causes:', causes)
            lease.close()
            db.close()
        '''
        output = self._run_held_lease_child(body, 'escape')
        self.assertIn("escaped: ['InvalidApiCall']", output)
        self.assertIn("causes: ['SocketError']", output)


@unittest.skipUnless(hasattr(os, 'fork'), 'os.fork required')
class TokenCallbackForkTest(unittest.TestCase):
    def test_child_cleanup_does_not_acquire_an_inherited_registry_lock(self):
        # No native provider/thread creation in the child: only exercise Python
        # registry cleanup. Native fork+thread continuation is not supported.
        script = textwrap.dedent('''
            import os, select, signal, threading, warnings
            from questdb import _client
            locked = threading.Event()
            release = threading.Event()
            def hold():
                with _client._debug_token_callbacks_lock():
                    locked.set()
                    release.wait(10)
            thread = threading.Thread(target=hold)
            thread.start()
            assert locked.wait(2)
            r, w = os.pipe()
            with warnings.catch_warnings():
                warnings.simplefilter('ignore', DeprecationWarning)
                pid = os.fork()
            if pid == 0:
                os.close(r)
                _client._debug_token_callbacks_size()
                os.write(w, b'1')
                os._exit(0)
            os.close(w)
            ready = select.select([r], [], [], 3)[0]
            data = os.read(r, 1) if ready else b''
            os.close(r)
            release.set()
            thread.join(2)
            if not ready:
                os.kill(pid, signal.SIGKILL)
            _, status = os.waitpid(pid, 0)
            assert data == b'1' and status == 0, (data, status)
        ''')
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        result = subprocess.run(
            [sys.executable, '-c', script], env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout)


@unittest.skipIf(
    importlib.util.find_spec('gevent') is None, 'gevent not installed')
class TokenProviderGreenletTest(unittest.TestCase):
    """A provider that waits on gevent I/O suspends its greenlet inside the
    token callback while the other greenlets on the main thread run. Each
    test runs in a child interpreter, because monkey-patching cannot be
    undone, and a hang there reads as a timeout."""

    def _run(self, script, timeout=60):
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            os.path.dirname(os.path.abspath(__file__)),
            env.get('PYTHONPATH'))))
        try:
            result = subprocess.run(
                [sys.executable, '-X', 'faulthandler', '-c',
                 textwrap.dedent(script)],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self.fail(f'child timed out after {exc.timeout} s: {exc.output}')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('OK', result.stdout)

    def test_exit_does_not_wait_for_a_suspended_provider_greenlet(self):
        # Regression: questdb's exit hook waited for every callback inside
        # the client's callback gate, this one included. The greenlet can
        # only resume once the main thread runs the hub again, which it
        # never did, so the interpreter never exited, and Ctrl-C did not
        # end it -- even though the provider's own wait is bounded.
        self._run('''
            from gevent import monkey
            monkey.patch_all()
            import socket
            import gevent
            import gevent.event
            import questdb
            listener = socket.socket()
            listener.bind(('127.0.0.1', 0))
            listener.listen(8)
            entered = gevent.event.Event()
            def provider():
                entered.set()
                gevent.sleep(3)
                return 'tok'
            sender = questdb.Sender(
                questdb.Protocol.Http, '127.0.0.1',
                listener.getsockname()[1], bearer_token_provider=provider,
                auto_flush=False, protocol_version=2, retry_timeout=0)
            sender.establish()
            sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
            gevent.spawn(sender.flush)
            assert entered.wait(5)
            print('OK', flush=True)
        ''', timeout=30)

    @unittest.skipIf(
        platform.python_implementation() == 'PyPy',
        "PyPy's greenlet module is Python code, so greenlets are not told "
        'apart there')
    def test_an_exception_thrown_into_a_provider_stays_in_its_greenlet(self):
        # Regression: an exception gevent throws into a greenlet inside its
        # token callback -- a Timeout, the GreenletExit of kill() -- is not an
        # Exception, so it is parked like a signal for the main thread. It
        # was raised in whichever greenlet ran next once no callback was
        # left: here the other one, A. B never saw its own Timeout, and its
        # kill() was swallowed, B running on.
        self._run('''
            from gevent import monkey
            monkey.patch_all()
            import socket
            import gevent
            import gevent.event
            import questdb
            probe = socket.socket()
            probe.bind(('127.0.0.1', 0))
            port = probe.getsockname()[1]
            probe.close()  # nothing listens: every flush fails after its token
            def sender(provider):
                s = questdb.Sender(
                    questdb.Protocol.Http, '127.0.0.1', port,
                    bearer_token_provider=provider, auto_flush=False,
                    protocol_version=2, retry_timeout=0)
                s.establish()
                return s
            def flush(s):
                # A failed flush drops its rows: add one for every flush.
                s.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                s.flush()
            release_a = gevent.event.Event()
            def provider_a():
                release_a.wait()
                return 'a'
            def provider_b():
                gevent.sleep(5)
                return 'b'
            sender_a, sender_b = sender(provider_a), sender(provider_b)
            outcome = {}
            def a():
                try:
                    flush(sender_a)
                except questdb.QuestDBError:
                    pass
                gevent.sleep(0)
                outcome['a'] = 'done'
            def b_with_timeout():
                try:
                    with gevent.Timeout(0.1) as timeout:
                        flush(sender_b)
                except gevent.Timeout as exc:
                    outcome['b'] = exc is timeout
            def b_killed():
                try:
                    flush(sender_b)
                except questdb.QuestDBError:
                    pass
                outcome['b ran on'] = True
            for b, stop in ((b_with_timeout, None), (b_killed, 'kill')):
                outcome.clear()
                release_a.clear()
                greenlet_a = gevent.spawn(a)
                gevent.sleep(0.05)  # A is suspended in its provider
                greenlet_b = gevent.spawn(b)
                if stop == 'kill':
                    gevent.sleep(0.05)  # B is suspended in its provider
                    greenlet_b.kill(block=True, timeout=5)
                else:
                    greenlet_b.join(5)
                release_a.set()
                greenlet_a.join(5)
                assert greenlet_a.successful(), (b, greenlet_a.exception)
                assert outcome.get('a') == 'done', (b, outcome)
                assert greenlet_b.dead, b
                if stop == 'kill':
                    assert 'b ran on' not in outcome, outcome
                else:
                    assert outcome.get('b') is True, outcome
            print('OK', flush=True)
        ''')

    @unittest.skipIf(
        platform.python_implementation() == 'PyPy',
        "PyPy's greenlet module is Python code, so greenlets are not told "
        'apart there')
    def test_a_suspended_provider_does_not_bound_other_greenlets_waits(self):
        # Regression: token callbacks were counted per OS thread, so while
        # one greenlet waited inside a provider, every other greenlet on the
        # main thread counted as inside a token callback too. Its
        # QuestDB.close() gave up after two seconds, leaving the handle
        # closing, instead of waiting for the lease another greenlet held.
        # The mock servers run in a separate, unpatched process.
        self._run('''
            from gevent import monkey
            monkey.patch_all()
            import subprocess
            import sys
            import time
            import gevent
            import gevent.event
            servers = subprocess.Popen(
                [sys.executable, '-c',
                 'import sys\\n'
                 'from qwp_ws_ack_server import QwpAckServer\\n'
                 'from mock_server import HttpServer\\n'
                 'with QwpAckServer() as ws, HttpServer() as http:\\n'
                 '    print(ws.port, http.port, flush=True)\\n'
                 '    sys.stdin.read()\\n'],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            ws_port, http_port = map(int, servers.stdout.readline().split())
            import questdb
            in_provider = gevent.event.Event()
            def provider():
                in_provider.set()
                gevent.sleep(10)
                return 'tok'
            def suspended_flush():
                sender = questdb.Sender.from_conf(
                    f'http::addr=127.0.0.1:{http_port};',
                    bearer_token_provider=provider, auto_flush=False)
                sender.establish()
                sender.row('t', columns={'v': 1}, at=questdb.ServerTimestamp)
                sender.flush()
            db = questdb.connect(
                f'ws::addr=127.0.0.1:{ws_port};lazy_connect=true;')
            lease = db.sender()
            def return_lease_later():
                gevent.sleep(3)
                lease.close(flush=False)
            gevent.spawn(suspended_flush)
            assert in_provider.wait(5)
            gevent.spawn(return_lease_later)
            started = time.monotonic()
            db.close(timeout=10)
            assert time.monotonic() - started >= 2.5
            servers.stdin.close()
            servers.wait(10)
            print('OK', flush=True)
        ''')


class TokenProviderTypingTest(unittest.TestCase):
    def test_connect_annotations_resolve_without_importing_auth(self):
        script = textwrap.dedent('''
            import sys
            from typing import Callable, Optional, Union, get_type_hints
            import questdb

            assert 'questdb.auth' not in sys.modules
            hints = get_type_hints(questdb.connect)
            assert 'questdb.auth' not in sys.modules
            assert hints['conf_str'] == Optional[str]
            assert hints['return'] is questdb.QuestDB

            from questdb.auth import BearerTokenProvider
            from questdb.auth._token_provider import (
                BearerTokenProvider as compatibility_provider)
            assert compatibility_provider is BearerTokenProvider
            assert hints['bearer_token_provider'] == Optional[
                Union[BearerTokenProvider, Callable[[], str]]]
            assert get_type_hints(questdb.connect) == hints
        ''')
        env = os.environ.copy()
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (
            os.path.dirname(os.path.dirname(questdb.__file__)),
            env.get('PYTHONPATH'))))
        result = subprocess.run(
            [sys.executable, '-c', script], env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout)

    @unittest.skipUnless(
        importlib.util.find_spec('mypy'), 'optional mypy not installed')
    def test_supported_sources_snapshots_and_adapters_typecheck(self):
        root = Path(__file__).resolve().parent.parent
        env = os.environ.copy()
        env['MYPYPATH'] = str(root / 'src')
        with tempfile.TemporaryDirectory() as cache:
            result = subprocess.run(
                [sys.executable, '-m', 'mypy', '--no-incremental',
                 '--cache-dir', cache, '--follow-imports=silent',
                 # The fixture marks calls that must fail to type-check.
                 '--warn-unused-ignores',
                 # Existing TaggedEnum stub diagnostic, unrelated to this API.
                 '--disable-error-code=misc',
                 str(root / 'test' / 'typing_token_providers.py')],
                cwd=root, env=env, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout)


class CleartextWarningTest(unittest.TestCase):
    """Spec section 9: a provider used without TLS is warned about once per
    process."""

    def setUp(self):
        self._warned = _client._tp_cleartext_warned
        _client._tp_cleartext_warned = False

    def tearDown(self):
        _client._tp_cleartext_warned = self._warned

    def test_a_provider_without_tls_is_warned_about_once(self):
        with self.assertLogs('questdb', level='WARNING') as captured:
            questdb.Sender.from_conf(
                'ws::addr=127.0.0.1:9000;',
                bearer_token_provider=lambda: 't').close()
            questdb.Sender.from_conf(
                'http::addr=127.0.0.1:9000;',
                bearer_token_provider=lambda: 't').close()
            questdb.connect(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                bearer_token_provider=lambda: 't').close()
        self.assertEqual(len(captured.records), 1, captured.output)
        self.assertIn('over ws:: (no TLS)', captured.output[0])
        self.assertIn('use wss:: in production', captured.output[0])

    def test_a_pool_without_tls_is_warned_about(self):
        with self.assertLogs('questdb', level='WARNING') as captured:
            questdb.connect(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                bearer_token_provider=lambda: 't').close()
        self.assertEqual(len(captured.records), 1, captured.output)

    def test_tls_or_no_provider_is_not_warned_about(self):
        with self.assertNoLogs('questdb', level='WARNING'):
            questdb.Sender.from_conf(
                'wss::addr=127.0.0.1:9000;',
                bearer_token_provider=lambda: 't').close()
            questdb.Sender.from_conf('ws::addr=127.0.0.1:9000;').close()
        self.assertFalse(_client._tp_cleartext_warned)


if __name__ == '__main__':
    unittest.main()
