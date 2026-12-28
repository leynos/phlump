"""Own a PGlite child process and its private generated socket bridge.

``PGliteManager`` prepares the bridge and its dependencies, starts and stops
only its child, and supplies framework-specific connection settings. Startup
delegates bounded TCP and Unix polling to ``readiness.wait_for_listener``.
The generated JavaScript loads the packaged ``cycles.cjs`` protocol adapter,
configures extensions from ``extensions``, and reports its listening event
with a per-start token. ``utils`` locates Node dependencies and checks legacy
connections; the SQLAlchemy manager subclasses this lifecycle. A failed
readiness deadline terminates the child and escalates to kill after five
seconds. Readiness diagnostics use the configured log level.
"""

import json
import logging
import os
import secrets
import subprocess  # nosec B404 - subprocess needed for npm/node process management
import sys
import tempfile
import time

from importlib.resources import files
from pathlib import Path
from textwrap import dedent
from typing import Any

import psutil

from py_pglite import __version__
from py_pglite.config import PGliteConfig
from py_pglite.diagnostics import drain_output
from py_pglite.extensions import SUPPORTED_EXTENSIONS
from py_pglite.readiness import ProbeSchedule
from py_pglite.readiness import connect_listener
from py_pglite.readiness import wait_for_listener
from py_pglite.utils import find_pglite_modules


# Allow adjacent asyncpg connection batches to overlap while the socket server
# observes disconnects; PGlite still serializes their database operations.
_MAX_CLIENT_CONNECTIONS = 32


class PGliteManager:
    """Manages PGlite process lifecycle for testing.

    Framework-agnostic PGlite process manager. Provides database connections
    through framework-specific methods that require their respective dependencies.
    """

    def __init__(self, config: PGliteConfig | None = None):
        """Initialize PGlite manager.

        Args:
            config: Configuration for PGlite. If None, uses defaults.
        """
        self.config = config or PGliteConfig()
        self.process: subprocess.Popen[str] | None = None
        self.work_dir: Path | None = None
        self._original_cwd: str | None = None
        self._shared_engine: Any | None = None
        self._readiness_path: Path | None = None
        self._readiness_token: str | None = None
        self._owned_socket_identity: tuple[int, int] | None = None

        # Keep each server's diagnostics independent of other managers and
        # handlers installed by the embedding application.
        self.logger = logging.Logger(f"{__name__}.server", self.config.log_level_int)
        self.logger.parent = logging.getLogger(__name__)
        if not self.logger.hasHandlers():
            self.logger.addHandler(logging.StreamHandler(sys.stdout))

    def __enter__(self) -> "PGliteManager":
        """Context manager entry."""
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Context manager exit."""
        self.stop()

    def _setup_work_dir(self) -> Path:
        """Setup working directory for PGlite files."""
        if self.config.work_dir:
            work_dir = self.config.work_dir
            work_dir.mkdir(parents=True, exist_ok=True)
        else:
            work_dir = Path(tempfile.mkdtemp(prefix="py-pglite-"))

        # Create package.json if it doesn't exist
        package_json = work_dir / "package.json"
        if not package_json.exists():
            package_content = {
                "name": "py-pglite-env",
                "version": __version__,
                "description": "PGlite test environment for py-pglite",
                "scripts": {"start": "node pglite_manager.js"},
                "dependencies": {
                    "@electric-sql/pglite": "0.5.17",
                    "@electric-sql/pglite-pgvector": "0.0.18",
                    "@electric-sql/pglite-socket": "0.2.20",
                },
            }
            with open(package_json, "w") as f:
                json.dump(package_content, f, indent=2)

        # Create pglite_manager.js if it doesn't exist
        manager_js = work_dir / "pglite_manager.js"
        script = self._listener_script()
        if manager_js.exists():
            if manager_js.read_text() != script:
                raise RuntimeError(f"Incompatible PGlite manager script: {manager_js}")
        else:
            with open(manager_js, "w") as f:
                f.write(script)

        return work_dir

    def _listener_script(self) -> str:
        """Configure both transports with the same bridge and shutdown policy."""
        ext_requires = []
        ext_configs = []
        if self.config.extensions:
            for ext_name in self.config.extensions:
                ext_info = SUPPORTED_EXTENSIONS[ext_name]
                ext_requires.append(
                    f"const {{ {ext_info['name']} }} = require('{ext_info['module']}');"
                )
                ext_configs.append(f"    {ext_name}: {ext_info['name']}")

        ext_requires_str = "\n".join(ext_requires)
        ext_configs_str = ",\n".join(ext_configs)
        extensions_obj_str = f"{{\n{ext_configs_str}\n}}" if ext_configs else "{}"
        address = (
            {"host": self.config.tcp_host, "port": self.config.tcp_port}
            if self.config.use_tcp
            else {"path": str(self.config.socket_path)}
        )
        marker_script = self._ready_marker_script().replace(
            "\n", "\n                        "
        )
        return dedent(f"""
            const {{ PGlite }} = require('@electric-sql/pglite');
            const {{ PGLiteSocketServer }} = require('@electric-sql/pglite-socket');
            const {{ linkSync, statSync, unlinkSync, writeFileSync }} = require('node:fs');
            {ext_requires_str}

            {files("py_pglite").joinpath("cycles.cjs").read_text()}

            const address = {json.dumps(address)};

            async function startServer() {{
                try {{
                    // Create a PGlite instance with extensions
                    const db = new PGlite({{
                        extensions: {extensions_obj_str}
                    }});

                    // Create and start a socket server
                    const server = new PGLiteSocketServer({{
                        maxConnections: {_MAX_CLIENT_CONNECTIONS},
                        db,
                        ...address,
                    }});
                    protectQueryCycles(server, db);
                    server.addEventListener('listening', () => {{
                        {marker_script}
                    }});
                    await server.start();
                    console.log('Server started', address);

                    async function shutdown() {{
                        try {{
                            await server.stop();
                            await db.close();
                            console.log('Server stopped and database closed');
                        }} catch (err) {{
                            console.error('Error during shutdown:', err);
                        }}
                        process.exit(0);
                    }}
                    process.once('SIGINT', shutdown);
                    process.once('SIGTERM', shutdown);
                }} catch (err) {{
                    console.error('Failed to start PGlite server:', err);
                    process.exit(1);
                }}
            }}

            startServer();
        """).strip()

    @staticmethod
    def _ready_marker_script() -> str:
        """Publish complete child and socket identity before readiness polling."""
        return dedent("""
            const marker = process.env.PY_PGLITE_READY_FILE;
            const token = process.env.PY_PGLITE_READY_TOKEN;
            if (!marker || !token) throw new Error('Missing readiness signal');
            let socket = null;
            if (address.path) {
                const bound = statSync(address.path, { bigint: true });
                if (!bound.isSocket()) throw new Error('Bound path is not a socket');
                socket = { dev: String(bound.dev), ino: String(bound.ino) };
            }
            const pending = `${marker}.pending`;
            writeFileSync(pending, JSON.stringify({ pid: process.pid, token, socket }),
                          { flag: 'wx', mode: 0o600 });
            try {
                // Linking a complete file publishes proof without replacing a peer marker.
                linkSync(pending, marker);
            } finally {
                unlinkSync(pending);
            }
        """).strip()

    def _cleanup_socket(self) -> None:
        """Clean up the PGlite socket file."""
        # Skip cleanup for TCP mode
        if self.config.use_tcp:
            return

        socket_path = Path(self.config.socket_path)
        if socket_path.exists():
            try:
                socket_path.unlink()
                self.logger.info(f"Cleaned up socket at {socket_path}")
            except Exception as e:
                self.logger.warning(f"Failed to clean up socket: {e}")

    def _assert_socket_available(self) -> None:
        """Protect another server's socket from replacement during startup."""
        if not self.config.use_tcp and Path(self.config.socket_path).exists():
            raise RuntimeError(
                f"PGlite socket already exists: {self.config.socket_path}"
            )

    def _kill_existing_processes(self) -> None:
        """Kill any existing PGlite processes that might conflict with this socket."""
        try:
            # Fix for issue #31: Compare work directory, not socket directory
            # Socket and work directories are different by design for isolation
            # Use work_dir if available, otherwise fall back to socket directory
            if hasattr(self, "work_dir") and self.work_dir:
                my_target_dir = str(self.work_dir)
                comparison_type = "work directory"
            else:
                my_target_dir = str(Path(self.config.socket_path).parent)
                comparison_type = "socket directory"

            for proc in psutil.process_iter(["pid", "name", "cmdline", "cwd"]):
                if proc.info["cmdline"] and any(
                    "pglite_manager.js" in cmd for cmd in proc.info["cmdline"]
                ):
                    # Use exact directory match to avoid killing processes in similar paths
                    try:
                        proc_cwd = proc.info.get("cwd", "")
                        if proc_cwd == my_target_dir:
                            pid = proc.info["pid"]
                            self.logger.info(
                                f"Killing existing PGlite process: {pid} (matching {comparison_type})"
                            )
                            proc.kill()
                            proc.wait(timeout=5)
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        # Process already gone or can't access it
                        continue
        except Exception as e:
            self.logger.warning(f"Error killing existing PGlite processes: {e}")

    def _install_dependencies(self, work_dir: Path) -> None:
        """Install npm dependencies if needed."""
        if not self.config.auto_install_deps:
            return

        node_modules = work_dir / "node_modules"
        if self.config.node_modules_check and not node_modules.exists():
            self.logger.info("Installing npm dependencies...")
            # nosec B603,B607 - npm install with fixed args, safe for testing library
            result = subprocess.run(
                ["npm", "install"],
                cwd=work_dir,
                capture_output=True,
                text=True,
                check=True,
                timeout=60,  # Add timeout for npm install
            )
            self.logger.info(f"npm install completed: {result.stdout}")

    @staticmethod
    def _new_readiness_token() -> str:
        """Give each spawn its own proof even when a PID is reused."""
        return secrets.token_hex(16)

    def _clear_readiness_signal(self) -> None:
        """Discard proof only after successful startup or confirmed exit."""
        marker, self._readiness_path = self._readiness_path, None
        self._readiness_token = None
        if marker is not None:
            for path in (marker, Path(f"{marker}.pending")):
                try:
                    path.unlink(missing_ok=True)
                except OSError as error:
                    self.logger.warning("Cannot remove readiness marker: %s", error)

    def _readiness_signal(self) -> tuple[Path, int, str]:
        """Identify the marker written by this process after its bind."""
        child = self.process
        if child is None:
            raise ConnectionRefusedError("No child readiness signal")
        marker = self._readiness_path
        if marker is None:
            raise ConnectionRefusedError("No child readiness signal")
        token = self._readiness_token
        if token is None:
            raise ConnectionRefusedError("No child readiness signal")
        return marker, child.pid, token

    @staticmethod
    def _read_marker_payload(marker: Path) -> dict[str, object]:
        """Reject an absent, partial or malformed child marker."""
        try:
            payload = json.loads(marker.read_text())
        except (FileNotFoundError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ConnectionRefusedError("Child has not published readiness") from exc
        if not isinstance(payload, dict):
            raise ConnectionRefusedError("Invalid readiness marker")
        return payload

    @staticmethod
    def _decimal_identity(value: object) -> int:
        """Decode a child-published BigInt without accepting coercible values."""
        if not isinstance(value, str) or not value.isdecimal():
            raise ConnectionRefusedError("Invalid socket identity")
        # A device or inode fits in 64 bits. Reject oversized input before
        # conversion so a malformed marker cannot mask a startup exception.
        if len(value) > 20:
            raise ConnectionRefusedError("Invalid socket identity")
        return int(value)

    def _parse_socket_identity(self, socket: object) -> tuple[int, int] | None:
        """Require the marker's socket payload to match this transport."""
        if self.config.use_tcp:
            if socket is not None:
                raise ConnectionRefusedError("TCP readiness contained a Unix socket")
            return None
        if not isinstance(socket, dict):
            raise ConnectionRefusedError("Unix readiness lacks socket identity")
        device = self._decimal_identity(socket.get("dev"))
        inode = self._decimal_identity(socket.get("ino"))
        return device, inode

    def _readiness_marker(self) -> tuple[int, int] | None:
        """Read only a complete marker from this child and startup generation."""
        marker, pid, token = self._readiness_signal()
        payload = self._read_marker_payload(marker)
        if payload.get("pid") != pid:
            raise ConnectionRefusedError("Readiness signal belongs to another child")
        if payload.get("token") != token:
            raise ConnectionRefusedError("Readiness signal belongs to another child")
        return self._parse_socket_identity(payload.get("socket"))

    def _probe_listener(self, config: PGliteConfig, remaining: float) -> None:
        """Record this child's socket identity and verify it before connecting."""
        identity = self._readiness_marker()
        if not config.use_tcp:
            self._record_socket(identity)
            try:
                entry = Path(config.socket_path).stat()
            except FileNotFoundError as exc:
                raise ConnectionRefusedError("Child socket is missing") from exc
            if (entry.st_dev, entry.st_ino) != identity:
                raise ConnectionRefusedError("Child socket changed after bind")
        connect_listener(config, remaining)

    def _record_socket(self, identity: tuple[int, int] | None) -> None:
        """Retain only the identity published by this child generation."""
        if self._owned_socket_identity is None:
            self._owned_socket_identity = identity
        elif identity != self._owned_socket_identity:
            self.logger.warning(
                "Published socket identity mismatch at %s", self.config.socket_path
            )

    def start(self) -> None:
        """Start the PGlite server."""
        if self.process is not None:
            self.logger.warning("PGlite process already running")
            return

        # Setup work directory first so it's available for cleanup logic
        self.work_dir = self._setup_work_dir()

        # An existing Unix socket may belong to another live process.
        self._assert_socket_available()

        # Setup
        self._kill_existing_processes()

        self._original_cwd = os.getcwd()
        os.chdir(self.work_dir)
        ready = False

        try:
            # Install dependencies
            self._install_dependencies(self.work_dir)

            # Prepare environment for Node.js process
            env = os.environ.copy()
            if self.config.node_options:
                env["NODE_OPTIONS"] = self.config.node_options
                self.logger.info(
                    f"Using custom NODE_OPTIONS: {self.config.node_options}"
                )

            # Ensure Node.js can find the required modules
            node_modules_path = find_pglite_modules(self.work_dir)
            if node_modules_path:
                env["NODE_PATH"] = str(node_modules_path)
                self.logger.info(f"Setting NODE_PATH to: {node_modules_path}")

            self._readiness_token = self._new_readiness_token()
            self._readiness_path = (
                self.work_dir / f".pglite-ready-{self._readiness_token}"
            )
            env["PY_PGLITE_READY_FILE"] = str(self._readiness_path)
            env["PY_PGLITE_READY_TOKEN"] = self._readiness_token

            # Start PGlite process with limited output buffering
            self.logger.info("Starting PGlite server...")
            # nosec B603,B607 - node with fixed script, safe for testing library
            self.process = subprocess.Popen(
                ["node", "pglite_manager.js"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,  # Combine stderr with stdout
                text=True,
                bufsize=0,  # Unbuffered for real-time monitoring
                universal_newlines=True,
                env=env,
                preexec_fn=os.setsid
                if hasattr(os, "setsid")
                else None,  # Create new process group on Unix
            )

            wait_for_listener(
                self.process,
                self.config,
                ProbeSchedule(probe=self._probe_listener, logger=self.logger),
            )
            ready = True
            drain_output(self.process.stdout, self.logger)
            self.logger.info("PGlite server started successfully")

        finally:
            try:
                # A failed __enter__ never reaches __exit__. Only the synchronous
                # process layer has started, even for an async engine adapter.
                if ready:
                    self._clear_readiness_signal()
                else:
                    PGliteManager.stop(self)
            finally:
                if self._original_cwd:
                    os.chdir(self._original_cwd)

    def stop(self) -> None:
        """Log unconfirmed shutdown and retain process and proof for retry."""
        if self.process is None:
            self._clear_readiness_signal()
            return

        try:
            # poll() reaps a finished child. Its PID can then belong to a
            # different process, so never signal that numeric PID again.
            if self.process.poll() is None:
                self._signal_child(self.process, 15)
                self._reap_child(self.process)
        except Exception as error:
            # An unconfirmed shutdown still owns its endpoint. Keep the handle
            # so a later stop can retry without hiding a startup exception.
            self.logger.error("Cannot confirm PGlite shutdown: %s", error)
            return

        # A failed start may publish its marker after the last probe.
        self._capture_final_identity()
        self._clear_readiness_signal()
        self.process = None
        self._release_socket()

    def _capture_final_identity(self) -> None:
        """Only a reaped child's final publication can no longer change."""
        if self._readiness_path is not None:
            try:
                self._record_socket(self._readiness_marker())
            except OSError as error:
                self.logger.warning("No verified child socket at shutdown: %s", error)

    @staticmethod
    def _signal_child(child: subprocess.Popen[str], number: int) -> None:
        """Signal the private process group only when the child leads it."""
        if hasattr(os, "killpg") and hasattr(child, "pid"):
            try:
                if os.getpgid(child.pid) == child.pid:
                    os.killpg(child.pid, number)
                    return
            except OSError:
                pass
        if number == 15:
            child.terminate()
        else:
            child.kill()

    def _reap_child(self, child: subprocess.Popen[str]) -> None:
        """Bound both graceful shutdown and kill escalation."""
        try:
            child.wait(timeout=5)
            self.logger.info("PGlite server stopped gracefully")
        except subprocess.TimeoutExpired:
            self.logger.warning(
                "PGlite process didn't stop gracefully, force killing..."
            )
            self._signal_child(child, 9)
            child.wait(timeout=2)
            self.logger.info("PGlite server stopped forcefully")

    def _release_socket(self) -> None:
        """Remove only the socket inode observed for this child generation."""
        identity, self._owned_socket_identity = self._owned_socket_identity, None
        if not self.config.cleanup_on_exit or self.config.use_tcp:
            return
        if identity is None:
            self.logger.info(
                "Preserving %s without recorded identity", self.config.socket_path
            )
            return
        try:
            entry = Path(self.config.socket_path).stat()
        except FileNotFoundError:
            return
        except OSError as error:
            self.logger.warning("Cannot verify socket ownership: %s", error)
            return
        if (entry.st_dev, entry.st_ino) == identity:
            self._cleanup_socket()
        else:
            self.logger.warning(
                "Preserving %s after identity mismatch", self.config.socket_path
            )

    def is_running(self) -> bool:
        """Check if PGlite process is running."""
        return self.process is not None and self.process.poll() is None

    def _running_config(self) -> PGliteConfig:
        """Never provide connection details for an inactive generation."""
        if not self.is_running():
            raise RuntimeError("PGlite server is not running. Call start() first.")
        return self.config

    def get_connection_string(self) -> str:
        """Get the database connection string for framework-agnostic usage.

        Returns:
            PostgreSQL connection string

        Raises:
            RuntimeError: If PGlite server is not running
        """
        return self._running_config().get_connection_string()

    def get_dsn(self) -> str:
        """Get the database DSN string for framework-agnostic usage.

        Returns:
            PostgreSQL DSN string
        """
        return self._running_config().get_dsn()

    def wait_for_ready_basic(self, max_retries: int = 15, delay: float = 1.0) -> bool:
        """Wait for database to be ready using framework-agnostic connection test.

        Args:
            max_retries: Maximum number of connection attempts
            delay: Delay between attempts in seconds

        Returns:
            True if database becomes ready, False otherwise
        """
        from py_pglite.utils import check_connection

        for attempt in range(max_retries):
            try:
                # Use DSN format for direct psycopg connection testing
                if check_connection(self.config.get_dsn()):
                    self.logger.info(f"Database ready after {attempt + 1} attempts")
                    time.sleep(0.2)  # Small stability delay
                    return True
            except Exception as e:
                self.logger.warning(
                    f"Database not ready (attempt {attempt + 1}/{max_retries}): {e}"
                )

            if attempt < max_retries - 1:
                time.sleep(delay)
            else:
                self.logger.error(
                    f"Database failed to become ready after {max_retries} attempts"
                )

        return False

    def wait_for_ready(self, max_retries: int = 15, delay: float = 1.0) -> bool:
        """Wait for database to be ready (framework-agnostic).

        This is an alias for wait_for_ready_basic() to maintain API consistency
        across different manager types while keeping the base manager framework-agnostic.

        Args:
            max_retries: Maximum number of connection attempts
            delay: Delay between attempts in seconds

        Returns:
            True if database becomes ready, False otherwise
        """
        return self.wait_for_ready_basic(max_retries=max_retries, delay=delay)

    def restart(self) -> None:
        """Restart the PGlite server.

        Stops the current server if running and starts a new one.
        """
        if self.process is not None:
            self.stop()
            if self.process is not None:
                raise RuntimeError("Cannot restart before confirming shutdown")
        self.start()

    def get_psycopg_uri(self) -> str:
        """Get the database URI for psycopg usage.

        Returns:
            PostgreSQL URI string compatible with psycopg

        Raises:
            RuntimeError: If PGlite server is not running
        """
        return self._running_config().get_psycopg_uri()

    def get_asyncpg_uri(self) -> str:
        """Get the database URI for asyncpg usage.

        Returns:
            PostgreSQL URI string compatible with asyncpg.connect()

        Raises:
            RuntimeError: If PGlite server is not running
        """
        return self._running_config().get_asyncpg_uri()
