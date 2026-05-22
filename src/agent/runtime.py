"""Agent Runtime — Manages agent process lifecycle with pipe draining.

Fixes:
- Issue #1739: Drain runtime stdout and stderr pipes — process lifecycle
"""

import os
import select
import signal
import subprocess
import logging
import threading
import time
from enum import Enum
from typing import Dict, Optional, Tuple

logger = logging.getLogger(__name__)


class RuntimeState(Enum):
    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    CRASHED = "crashed"


class AgentRuntime:
    def __init__(self):
        self._processes: Dict[str, subprocess.Popen] = {}
        self._states: Dict[str, RuntimeState] = {}
        self._output: Dict[str, Dict[str, str]] = {}  # {agent_id: {stdout: ..., stderr: ...}}
        self._drain_threads: Dict[str, threading.Thread] = {}

    def start(self, agent_id: str, command: list, env: Optional[Dict] = None) -> bool:
        """Start an agent process with proper pipe handling."""
        if agent_id in self._processes and self._processes[agent_id].poll() is None:
            logger.warning(f"Agent {agent_id} is already running")
            return False

        self._states[agent_id] = RuntimeState.STARTING
        self._output[agent_id] = {"stdout": "", "stderr": ""}

        process_env = os.environ.copy()
        if env:
            process_env.update(env)
        process_env["AO_AGENT_ID"] = agent_id

        try:
            proc = subprocess.Popen(
                command,
                env=process_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            self._processes[agent_id] = proc
            self._states[agent_id] = RuntimeState.RUNNING
            self._output[agent_id] = {"stdout": "", "stderr": ""}

            # Start background drain thread to prevent pipe buffer deadlock
            drain_thread = threading.Thread(
                target=self._drain_pipes_background,
                args=(agent_id,),
                daemon=True,
                name=f"drain-{agent_id[:8]}",
            )
            self._drain_threads[agent_id] = drain_thread
            drain_thread.start()

            logger.info(f"Agent {agent_id} started (PID: {proc.pid})")
            return True
        except Exception as e:
            self._states[agent_id] = RuntimeState.CRASHED
            logger.error(f"Failed to start agent {agent_id}: {e}")
            return False

    def _drain_pipes_background(self, agent_id: str) -> None:
        """Background thread that continuously drains stdout/stderr to prevent deadlock."""
        proc = self._processes.get(agent_id)
        if not proc:
            return

        try:
            while proc.poll() is None:
                self._drain_available(agent_id, timeout=0.5)
                time.sleep(0.1)
            # Final drain after process exits
            self._drain_available(agent_id, timeout=1.0)
        except Exception as e:
            logger.debug(f"Drain thread for {agent_id} ended: {e}")

    def _drain_available(self, agent_id: str, timeout: float = 0.1) -> None:
        """Read available data from stdout/stderr pipes without blocking.

        Uses select() to check if data is available, then reads it.
        This prevents the pipe buffer from filling up and deadlocking the child.
        """
        proc = self._processes.get(agent_id)
        if not proc or proc.stdout is None or proc.stderr is None:
            return

        pipes = []
        if proc.stdout:
            pipes.append(proc.stdout)
        if proc.stderr:
            pipes.append(proc.stderr)

        if not pipes:
            return

        try:
            readable, _, _ = select.select(pipes, [], [], timeout)
            for pipe in readable:
                data = os.read(pipe.fileno(), 4096)
                if data:
                    text = data.decode(errors="replace")
                    if pipe == proc.stdout:
                        self._output[agent_id]["stdout"] += text
                        logger.debug(f"Agent {agent_id} stdout: {text.rstrip()}")
                    elif pipe == proc.stderr:
                        self._output[agent_id]["stderr"] += text
                        logger.debug(f"Agent {agent_id} stderr: {text.rstrip()}")
        except (OSError, ValueError):
            # Pipe closed or process exited
            pass

    def drain_pipes(self, agent_id: str) -> Tuple[str, str]:
        """Manually drain all available stdout/stderr for an agent.

        This can be called at any time to read buffered output without
        waiting for the process to exit.

        Returns:
            Tuple of (stdout_text, stderr_text) captured so far.
        """
        if agent_id not in self._processes:
            return ("", "")

        self._drain_available(agent_id, timeout=0.5)
        output = self._output.get(agent_id, {"stdout": "", "stderr": ""})
        return (output["stdout"], output["stderr"])

    def stop(self, agent_id: str, timeout: int = 10) -> bool:
        """Stop an agent process, draining pipes before and after termination."""
        proc = self._processes.get(agent_id)
        if not proc or proc.poll() is not None:
            return False

        self._states[agent_id] = RuntimeState.STOPPING

        # Drain pipes first to unblock any process stuck on a full pipe buffer
        self.drain_pipes(agent_id)

        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Drain one more time before killing
            self.drain_pipes(agent_id)
            proc.kill()
            proc.wait()

        # Final drain to capture any output written during shutdown
        self.drain_pipes(agent_id)

        # Clean up drain thread
        drain_thread = self._drain_threads.pop(agent_id, None)
        if drain_thread and drain_thread.is_alive():
            drain_thread.join(timeout=2.0)

        self._states[agent_id] = RuntimeState.STOPPED
        logger.info(f"Agent {agent_id} stopped")
        return True

    def get_state(self, agent_id: str) -> RuntimeState:
        proc = self._processes.get(agent_id)
        if proc and proc.poll() is not None:
            self._states[agent_id] = RuntimeState.CRASHED
        return self._states.get(agent_id, RuntimeState.STOPPED)

    def is_running(self, agent_id: str) -> bool:
        proc = self._processes.get(agent_id)
        return proc is not None and proc.poll() is None

    def get_output(self, agent_id: str) -> Dict[str, str]:
        """Get captured stdout/stderr output for an agent.

        Returns:
            Dict with 'stdout' and 'stderr' keys containing all captured text.
            Returns empty strings if agent has no recorded output.
        """
        return self._output.get(agent_id, {"stdout": "", "stderr": ""})
