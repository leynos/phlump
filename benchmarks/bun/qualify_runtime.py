"""Opt-in pytest plugin to run unmodified driver tests with a specific pair.

Load explicitly with -p qualify_runtime. Only private test caches are permitted.
"""

import os

from pathlib import Path

import psutil

from compare import MODES
from compare import verify_lock_parity
from compare import verify_tools

from py_pglite import PGliteConfig
from py_pglite import PGliteManager


def pytest_configure(config):
    mode = os.environ["PHLUMP_PAIR"]
    verify_lock_parity()
    verify_tools(mode)
    installer, runtime = MODES[mode]
    cache = Path(os.environ["PHLUMP_EXPERIMENT"]).resolve() / mode
    os.environ.update(
        PY_PGLITE_CACHE_DIR=str(cache / "runtime"),
        BUN_INSTALL_CACHE_DIR=str(cache / "bun"),
        npm_config_cache=str(cache / "npm"),
    )
    original_init = PGliteConfig.__post_init__
    original_start = PGliteManager.start

    def configure(self):
        self.npm_binary = str(installer)
        self.node_binary = str(runtime)
        original_init(self)

    def start(self):
        original_start(self)
        actual = Path(psutil.Process(self.process.pid).exe()).name
        if actual != mode.split("-")[-1]:
            self.process.terminate()
            self.process.wait(timeout=5)
            raise RuntimeError(f"expected {mode}, got {actual}")

    PGliteConfig.__post_init__ = configure
    PGliteManager.start = start

    def restore():
        PGliteConfig.__post_init__ = original_init
        PGliteManager.start = original_start

    config.add_cleanup(restore)
