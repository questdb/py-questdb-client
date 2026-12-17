import contextlib
import importlib.util
import io
import os
import pathlib
import subprocess
import unittest
from unittest import mock

import patch_path


PROJ_ROOT = patch_path.PROJ_ROOT


def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestProjCibuildwheelRouting(unittest.TestCase):

    def test_cibuildwheel_runs_through_arrow_lock_wrapper(self):
        proj = _load_module('questdb_test_proj', PROJ_ROOT / 'proj.py')
        with mock.patch.object(proj, '_run') as run, \
                mock.patch.object(proj.sys, 'platform', 'linux'), \
                mock.patch.object(proj.platform, 'machine', return_value='x86_64'):
            proj.cibuildwheel('--only', 'cp312-manylinux_x86_64')

        run.assert_called_once_with(
            proj.PYTHON,
            PROJ_ROOT / 'ci' / 'run_cibuildwheel.py',
            '--platform', 'linux',
            '--output-dir', 'dist',
            '--archs', 'x86_64',
            '--only', 'cp312-manylinux_x86_64')


class TestCibuildwheelArrowLockGuard(unittest.TestCase):

    def setUp(self):
        self.wrapper = _load_module(
            'questdb_test_run_cibuildwheel',
            PROJ_ROOT / 'ci' / 'run_cibuildwheel.py')
        self.guard_command = [
            self.wrapper.sys.executable,
            str(PROJ_ROOT / 'c-questdb-client' / 'ci' /
                'check_arrow_ffi_lock.py'),
        ]

    def test_arrow_lock_guard_runs_before_cibuildwheel(self):
        args = ['--only', 'cp312-manylinux_x86_64']
        with mock.patch.object(self.wrapper.subprocess, 'check_call') as run, \
                mock.patch.object(self.wrapper.sys, 'argv', ['wrapper', *args]):
            self.wrapper.main()

        self.assertEqual(run.call_args_list, [
            mock.call(self.guard_command),
            mock.call([
                self.wrapper.sys.executable, '-m', 'cibuildwheel', *args,
            ], cwd=PROJ_ROOT),
        ])

    def test_arrow_lock_failure_prevents_cibuildwheel(self):
        error = subprocess.CalledProcessError(1, self.guard_command)
        with mock.patch.object(
                self.wrapper.subprocess, 'check_call', side_effect=error) as run, \
                self.assertRaises(subprocess.CalledProcessError) as raised:
            self.wrapper.main()

        self.assertIs(raised.exception, error)
        run.assert_called_once_with(self.guard_command)


class TestCibuildwheelImagePull(unittest.TestCase):

    CI_ARGS = ['--output-dir', 'wheelhouse', '.']
    IMAGE = 'quay.io/pypa/musllinux_1_2_x86_64@sha256:' + 'ab' * 32

    def setUp(self):
        self.wrapper = _load_module(
            'questdb_test_run_cibuildwheel',
            PROJ_ROOT / 'ci' / 'run_cibuildwheel.py')
        self.cibuildwheel_command = [
            self.wrapper.sys.executable, '-m', 'cibuildwheel']

    def main_calls(self, platform, args):
        """Run `main()` as on `platform`, and return the steps it took."""
        steps = mock.Mock()
        with mock.patch.object(
                    self.wrapper.subprocess, 'check_call', steps.check_call), \
                mock.patch.object(
                    self.wrapper, 'pull_linux_containers', steps.pull), \
                mock.patch.object(self.wrapper.sys, 'platform', platform), \
                mock.patch.object(self.wrapper.sys, 'argv', ['wrapper', *args]):
            self.wrapper.main()
        return steps.mock_calls

    def test_linux_ci_build_pulls_after_guard_and_before_cibuildwheel(self):
        for args in (self.CI_ARGS, ['--output-dir=wheelhouse', '.']):
            with self.subTest(args=args):
                calls = self.main_calls('linux', args)
                self.assertEqual(calls[1:], [
                    mock.call.pull(),
                    mock.call.check_call(
                        [*self.cibuildwheel_command, *args], cwd=PROJ_ROOT),
                ])
                self.assertIn(
                    'check_arrow_ffi_lock.py', calls[0].args[0][-1])

    def test_other_options_leave_the_pull_to_cibuildwheel(self):
        for args in (
                ['--only', 'cp312-manylinux_x86_64'],
                ['--archs=aarch64', *self.CI_ARGS],
                ['--platform', 'linux', '--output-dir', 'dist']):
            with self.subTest(args=args):
                calls = self.main_calls('linux', args)
                self.assertNotIn(mock.call.pull(), calls)
                self.assertEqual(calls[-1], mock.call.check_call(
                    [*self.cibuildwheel_command, *args], cwd=PROJ_ROOT))

    def test_macos_and_windows_builds_dont_pull(self):
        for platform in ('darwin', 'win32'):
            with self.subTest(platform=platform):
                calls = self.main_calls(platform, self.CI_ARGS)
                self.assertNotIn(mock.call.pull(), calls)

    def test_failed_pull_is_retried_with_backoff(self):
        failed = subprocess.CompletedProcess([], 1)
        pulled = subprocess.CompletedProcess([], 0)
        with mock.patch.object(
                    self.wrapper.subprocess, 'run',
                    side_effect=[failed, failed, pulled]) as run, \
                mock.patch.object(self.wrapper, 'time') as time, \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.wrapper.pull('docker', 'linux/amd64', self.IMAGE)

        command = ['docker', 'pull', '--platform=linux/amd64', self.IMAGE]
        self.assertEqual(run.call_args_list, [mock.call(command)] * 3)
        self.assertEqual(
            time.sleep.call_args_list, [mock.call(10), mock.call(20)])

    def test_pull_gives_up_after_the_last_attempt(self):
        with mock.patch.object(
                    self.wrapper.subprocess, 'run',
                    return_value=subprocess.CompletedProcess([], 1)) as run, \
                mock.patch.object(self.wrapper, 'time') as time, \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()), \
                self.assertRaisesRegex(
                    SystemExit, r'Could not pull .* in 4 attempts'):
            self.wrapper.pull('docker', 'linux/amd64', self.IMAGE)

        self.assertEqual(run.call_count, 4)
        self.assertEqual(
            time.sleep.call_args_list,
            [mock.call(10), mock.call(20), mock.call(40)])

    def test_pulls_each_listed_container(self):
        containers = [
            ('docker', 'linux/amd64', self.IMAGE),
            ('docker', 'linux/amd64', 'quay.io/pypa/manylinux_2_28_x86_64')]
        with mock.patch.object(
                    self.wrapper, 'linux_containers',
                    return_value=containers), \
                mock.patch.object(self.wrapper, 'pull') as pull:
            self.wrapper.pull_linux_containers()

        self.assertEqual(
            pull.call_args_list,
            [mock.call(*container) for container in containers])

    def test_unlisted_containers_leave_the_pull_to_cibuildwheel(self):
        error = AttributeError("no attribute 'get_build_steps'")
        stderr = io.StringIO()
        with mock.patch.object(
                    self.wrapper, 'linux_containers', side_effect=error), \
                mock.patch.object(self.wrapper, 'pull') as pull, \
                mock.patch.dict(self.wrapper.os.environ), \
                contextlib.redirect_stderr(stderr):
            self.wrapper.os.environ.pop('TF_BUILD', None)
            self.wrapper.pull_linux_containers()

        pull.assert_not_called()
        self.assertTrue(stderr.getvalue().startswith('warning: '))
        self.assertIn('get_build_steps', stderr.getvalue())

    def test_warning_is_an_azure_issue_on_azure_pipelines(self):
        stdout = io.StringIO()
        with mock.patch.dict(self.wrapper.os.environ, {'TF_BUILD': 'True'}), \
                contextlib.redirect_stdout(stdout):
            self.wrapper.warn('no pull')

        self.assertEqual(
            stdout.getvalue(), '##vso[task.logissue type=warning]no pull\n')

    @unittest.skipUnless(
        importlib.util.find_spec('cibuildwheel'), 'cibuildwheel not installed')
    def test_lists_containers_with_the_installed_cibuildwheel(self):
        env = {
            name: value for name, value in os.environ.items()
            if not name.startswith('CIBW_')}
        env.update(CIBW_BUILD='cp313-musllinux_x86_64', CIBW_ARCHS='x86_64')
        with mock.patch.dict(os.environ, env, clear=True):
            containers = self.wrapper.linux_containers()

        self.assertEqual(len(containers), 1)
        engine, platform, image = containers[0]
        self.assertEqual((engine, platform), ('docker', 'linux/amd64'))
        self.assertIn('musllinux', image)
        self.assertIn('x86_64', image)


class TestPinnedCiDependencies(unittest.TestCase):

    def setUp(self):
        self.deps = _load_module(
            'questdb_test_pip_install_deps',
            PROJ_ROOT / 'ci' / 'pip_install_deps.py')

    def test_unsatisfiable_explicit_pin_is_fatal(self):
        error = self.deps.UnsupportedDependency('no matching wheel')
        with mock.patch.object(
                self.deps, 'pip_install', side_effect=error), \
                self.assertRaisesRegex(
                    SystemExit,
                    r'Required dependency pyarrow==25\.0\.1 is not installable'):
            self.deps.pip_install_required('pyarrow', '25.0.1')

    def test_explicit_pin_verifies_the_installed_version(self):
        with mock.patch.object(self.deps, 'pip_install'), \
                mock.patch.object(
                    self.deps.importlib.metadata, 'version',
                    return_value='25.0.0'), \
                self.assertRaisesRegex(
                    SystemExit,
                    r'pyarrow==25\.0\.1 .* version 25\.0\.0 is installed'):
            self.deps.pip_install_required('pyarrow', '25.0.1')

    def test_main_preserves_numpy1_arrow_cap_and_explicit_pins(self):
        for pins in ([], ['--pyarrow-version=25.0.1', '--polars-version=1.32.3']):
            with self.subTest(pins=pins), \
                    mock.patch.object(self.deps, 'ensure_timezone'), \
                    mock.patch.object(self.deps, 'pip_install'), \
                    mock.patch.object(self.deps, 'pip_install_required') as required, \
                    mock.patch.object(self.deps, 'try_pip_install') as optional, \
                    mock.patch.object(
                        self.deps.platform, 'python_implementation',
                        return_value='PyPy'):
                self.deps.main(self.deps.arg_parser.parse_args(
                    ['--pandas-version=2.3.3', *pins]))
            self.assertIn(mock.call('numpy<2'), optional.call_args_list)
            self.assertIn(mock.call('pyarrow<26'), optional.call_args_list)
            self.assertNotIn(mock.call('pyarrow'), optional.call_args_list)
            if pins:
                self.assertIn(mock.call('pyarrow', '25.0.1'), required.call_args_list)
                self.assertIn(mock.call('polars', '1.32.3'), required.call_args_list)

    def test_pyyaml_is_installed_for_the_manifest_tests(self):
        """`TestManifest` skips without PyYAML, so every CI leg that
        installs test dependencies through this script tries to install
        it."""
        # Reported as PyPy so that `main` skips its check that the
        # required dependencies import.
        with mock.patch.object(self.deps, 'ensure_timezone'), \
                mock.patch.object(self.deps, 'pip_install'), \
                mock.patch.object(self.deps, 'pip_install_required'), \
                mock.patch.object(
                    self.deps, 'install_default_dataframe_dependencies'), \
                mock.patch.object(
                    self.deps, 'try_pip_install') as try_install, \
                mock.patch.object(
                    self.deps.platform, 'python_implementation',
                    return_value='PyPy'):
            self.deps.main(self.deps.arg_parser.parse_args([]))
        self.assertIn(mock.call('pyyaml'), try_install.call_args_list)

    def test_minimum_versions_are_not_upgraded_after_install(self):
        with mock.patch.object(self.deps, 'ensure_timezone'), \
                mock.patch.object(self.deps, 'pip_install') as install, \
                mock.patch.object(self.deps, 'check_versions') as check, \
                mock.patch.object(self.deps, 'pip_install_required') as required, \
                mock.patch.object(self.deps, 'try_pip_install') as optional, \
                mock.patch.object(
                    self.deps.platform, 'python_implementation',
                    return_value='PyPy'):
            self.deps.main(self.deps.arg_parser.parse_args(
                ['--min-versions', '--with-duckdb']))
        pins = dict(self.deps.MIN_VERSIONS, duckdb=self.deps.MIN_DUCKDB_VERSION)
        self.assertEqual(install.call_args_list, [
            mock.call('pip'), mock.call('setuptools'), mock.call('packaging'),
            mock.call([f'{name}=={version}' for name, version in pins.items()]),
            mock.call('psutil'),
        ])
        check.assert_called_once_with(pins)
        required.assert_not_called()
        # None of these depends on a pinned package, so none can upgrade one.
        self.assertEqual(optional.call_args_list, [
            mock.call('qrcode'), mock.call('pillow'),
            mock.call('sqlalchemy>=2'), mock.call('psycopg[binary]'),
            mock.call('gevent'), mock.call('pyyaml'),
        ])

    def test_minimum_versions_reject_conflicting_explicit_pins(self):
        for pin in ('--pandas-version=2.3.3', '--pyarrow-version=25.0.1',
                    '--polars-version=1.32.3'):
            with self.subTest(pin=pin), \
                    mock.patch.object(self.deps, 'pip_install') as install, \
                    mock.patch.object(self.deps.sys, 'stderr'), \
                    self.assertRaises(SystemExit) as cm:
                self.deps.main(self.deps.arg_parser.parse_args(
                    ['--min-versions', pin]))
            self.assertEqual(cm.exception.code, 2)
            install.assert_not_called()

    def test_gevent_is_installed_for_the_greenlet_test(self):
        """`test_scoped_calls_from_greenlets_on_one_thread` skips without
        gevent, so every CI leg that installs test dependencies through
        this script tries to install it."""
        # Reported as PyPy so that `main` skips its check that the
        # required dependencies import.
        with mock.patch.object(self.deps, 'ensure_timezone'), \
                mock.patch.object(self.deps, 'pip_install'), \
                mock.patch.object(self.deps, 'pip_install_required'), \
                mock.patch.object(
                    self.deps, 'install_default_dataframe_dependencies'), \
                mock.patch.object(
                    self.deps, 'try_pip_install') as try_install, \
                mock.patch.object(
                    self.deps.platform, 'python_implementation',
                    return_value='PyPy'):
            self.deps.main(self.deps.arg_parser.parse_args([]))
        self.assertIn(mock.call('gevent'), try_install.call_args_list)

    def test_unpinned_optional_dependency_remains_best_effort(self):
        error = self.deps.UnsupportedDependency('no matching wheel')
        with mock.patch.object(
                self.deps, 'pip_install', side_effect=error), \
                mock.patch.object(self.deps.sys, 'stderr'):
            self.deps.try_pip_install('pyarrow')
