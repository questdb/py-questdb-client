#!/usr/bin/env python3
"""Run the pre-build steps, then delegate to cibuildwheel.

The pre-build steps are:

* the Arrow FFI lock guard, and
* on Linux, pulling the container images that the builds run in.
"""

import dataclasses
import os
import pathlib
import subprocess
import sys
import time


PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]

# A failed pull is retried after 10 s, then 20 s, then 40 s.
PULL_ATTEMPTS = 4
PULL_FIRST_RETRY_DELAY_SECS = 10


def warn(message):
    if os.environ.get('TF_BUILD'):
        # Azure Pipelines also lists the warning on the run's summary page.
        print(f'##vso[task.logissue type=warning]{message}', flush=True)
    else:
        print(f'warning: {message}', file=sys.stderr, flush=True)


def has_options_besides_output_dir(args):
    """Whether `args` passes cibuildwheel an option other than `--output-dir`.

    Options such as `--only` and `--archs` change which builds run. CI passes
    only `--output-dir` and the project directory.
    """
    return any(
        arg.startswith('-') and arg.partition('=')[0] != '--output-dir'
        for arg in args)


def linux_containers():
    """List the containers that cibuildwheel will start for the Linux builds,
    as `(engine, platform, image)` tuples.

    This resolves the options as cibuildwheel does when given no option but
    `--output-dir`, as in CI. `CIBW_BUILD` and the rest of the environment,
    with `pyproject.toml`, select the builds.
    """
    # Imported here, so that the caller's fallback also covers a cibuildwheel
    # release that moves them.
    from cibuildwheel.architecture import Architecture
    from cibuildwheel.options import CommandLineArguments, compute_options
    from cibuildwheel.platforms import linux

    args = dataclasses.replace(
        CommandLineArguments.defaults(), package_dir=PROJECT_ROOT)
    options = compute_options(
        platform='linux', command_line_arguments=args, env=os.environ)
    configs = linux.get_python_configurations(
        options.globals.build_selector, options.globals.architectures)
    containers = []
    for step in linux.get_build_steps(options, configs):
        # Pick the platform as `linux.build()` does.
        arch = Architecture(step.platform_tag.split('_', 1)[1])
        container = (
            step.container_engine.name,
            linux.ARCHITECTURE_OCI_PLATFORM_MAP[arch].value,
            step.container_image)
        if container not in containers:
            containers.append(container)
    return containers


def pull(engine, platform, image):
    cmd = [engine, 'pull', f'--platform={platform}', image]
    for attempt in range(1, PULL_ATTEMPTS + 1):
        print(f'+ {" ".join(cmd)}', flush=True)
        if subprocess.run(cmd).returncode == 0:
            return
        if attempt < PULL_ATTEMPTS:
            delay = PULL_FIRST_RETRY_DELAY_SECS * 2 ** (attempt - 1)
            print(
                f'Pull failed (attempt {attempt} of {PULL_ATTEMPTS}), '
                f'retrying in {delay} s.',
                file=sys.stderr,
                flush=True)
            time.sleep(delay)
    raise SystemExit(f'Could not pull {image} in {PULL_ATTEMPTS} attempts.')


def pull_linux_containers():
    """Pull the images that the Linux builds run in, retrying failed pulls.

    cibuildwheel pulls an image with a single `docker create --pull=always`,
    so a connection that drops mid-download fails the job, e.g. with
    `failed to copy: httpReadSeeker: failed open: ...: EOF` from quay.io.
    When the image is already present, cibuildwheel passes `--pull=never`
    instead, and so uses the image pulled here.
    """
    try:
        containers = linux_containers()
    except Exception as error:
        # These are cibuildwheel internals, and CI installs the latest
        # cibuildwheel. If a release changes them, still build: cibuildwheel
        # then pulls the images itself, without retries.
        warn(
            'Could not list the container images to pull ahead of '
            f'cibuildwheel, which will pull them without retries: {error!r}')
        return
    for engine, platform, image in containers:
        pull(engine, platform, image)


def main():
    args = sys.argv[1:]
    subprocess.check_call([
        sys.executable,
        str(PROJECT_ROOT / 'c-questdb-client' / 'ci' /
            'check_arrow_ffi_lock.py'),
    ])
    # Only the Linux wheels build in containers. The images to pull are
    # those of the builds that CI's command line selects, so with any other
    # option, such as `--only`, cibuildwheel pulls the images itself.
    if (sys.platform.startswith('linux')
            and not has_options_besides_output_dir(args)):
        pull_linux_containers()
    subprocess.check_call([
        sys.executable,
        '-m',
        'cibuildwheel',
        *args,
    ], cwd=PROJECT_ROOT)


if __name__ == '__main__':
    main()
