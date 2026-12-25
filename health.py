"""Keeps a small record of how the server is doing, so an unexpected stop can be explained later."""
from __future__ import annotations

import asyncio
import faulthandler
import json
import os
import time
from collections import deque
from pathlib import Path
from typing import Any


def _read_int(path: str) -> int:
    try:
        text = Path(path).read_text().strip()
        return int(text) if text.isdigit() else 0
    except (OSError, ValueError):
        return 0


def memory_mb() -> tuple[int, int]:
    """(used, limit) for the container, or for this process when there is no container limit. 0 = unknown."""
    used = _read_int("/sys/fs/cgroup/memory.current") or _read_int("/sys/fs/cgroup/memory/memory.usage_in_bytes")
    limit = _read_int("/sys/fs/cgroup/memory.max") or _read_int("/sys/fs/cgroup/memory/memory.limit_in_bytes")
    if limit > 1 << 40:
        limit = 0
    return used >> 20, limit >> 20


def throttled_ms() -> int:
    """Total time the host has held this container back for using too much CPU."""
    try:
        for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines():
            if line.startswith("throttled_usec"):
                return int(line.split()[1]) // 1000
    except (OSError, ValueError):
        pass
    return 0


def process_mb() -> int:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) >> 10
    except OSError:
        pass
    return 0


def telegram_crypto() -> str:
    """Which library does Telegram's encryption. Without one it runs in Python, about 100 times slower."""
    try:
        from telethon.crypto import aes, libssl

        if aes.cryptg is not None:
            return "cryptg"
        return "libssl" if libssl.decrypt_ige else "python (slow)"
    except Exception:
        return "unknown"


class HealthMonitor:
    """Measures CPU, memory and event-loop delays, and saves them every few seconds.

    Free hosting plans stop a server that keeps using CPU (Wispbyte: about 15% of one core), so
    background work waits while the recent average is above ``cpu_target``.
    """

    INTERVAL = 5.0
    CPU_WINDOW = 30.0

    def __init__(self, data_dir: Path, logs: Any) -> None:
        self.path = Path(data_dir) / "last_run.json"
        self.crash_path = Path(data_dir) / "crash.log"
        self.logs = logs
        self.started = time.time()
        self.worst_delay_ms = 0
        self.recent_delay_ms = 0
        self._crash_file: Any = None
        self._task: asyncio.Task[None] | None = None
        try:
            self.cpu_target = float(os.environ.get("CPU_TARGET_PERCENT") or 9.0)
        except ValueError:
            self.cpu_target = 9.0
        self._cpu: deque[tuple[float, float]] = deque([(time.monotonic(), time.process_time())])
        self.peak_cpu = 0.0

    def cpu_percent(self) -> float:
        """Average use of one core over the last 30 seconds."""
        now, used = time.monotonic(), time.process_time()
        if now - self._cpu[-1][0] >= 1.0:
            self._cpu.append((now, used))
        while len(self._cpu) > 2 and now - self._cpu[1][0] >= self.CPU_WINDOW:
            self._cpu.popleft()
        since, before = self._cpu[0]
        return 100.0 * (used - before) / max(1.0, now - since)

    def is_busy(self) -> bool:
        return self.cpu_target > 0 and self.cpu_percent() > self.cpu_target

    def snapshot(self) -> dict[str, Any]:
        used, limit = memory_mb()
        return {
            "uptime_s": int(time.time() - self.started),
            "cpu_percent": round(self.cpu_percent(), 1),
            "peak_cpu_percent": round(self.peak_cpu, 1),
            "cpu_target": self.cpu_target,
            "telegram_crypto": telegram_crypto(),
            "process_mb": process_mb(),
            "container_mb": used,
            "container_limit_mb": limit,
            "throttled_ms": throttled_ms(),
            "delay_ms": self.recent_delay_ms,
            "worst_delay_ms": self.worst_delay_ms,
        }

    def _save(self, clean: bool) -> None:
        try:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps({**self.snapshot(), "clean": clean, "at": time.time()}))
            os.replace(tmp, self.path)
        except OSError:
            pass

    def start(self) -> None:
        self._report_last_run()
        try:
            self._crash_file = open(self.crash_path, "w", encoding="utf-8")
            faulthandler.enable(self._crash_file)
        except (OSError, RuntimeError):
            self._crash_file = None
        self._save(clean=False)
        self._task = asyncio.create_task(self._run(), name="health-monitor")

    def _report_last_run(self) -> None:
        try:
            last = json.loads(self.path.read_text())
        except (OSError, ValueError):
            return
        if last.get("clean"):
            return
        when = time.strftime("%H:%M:%S", time.gmtime(float(last.get("at") or 0)))
        self.logs.error(
            "system",
            f"The previous run stopped without warning at about {when} UTC after {last.get('uptime_s')}s: "
            f"CPU {last.get('cpu_percent')}% (peak {last.get('peak_cpu_percent')}%), process {last.get('process_mb')} MB, container {last.get('container_mb')} of "
            f"{last.get('container_limit_mb') or '?'} MB, delay {last.get('delay_ms')} ms "
            f"(worst {last.get('worst_delay_ms')} ms).",
        )
        try:
            trace = self.crash_path.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            trace = ""
        if trace:
            self.logs.error("system", f"Crash details: {trace[:1500]}")

    async def _run(self) -> None:
        next_save = time.monotonic() + self.INTERVAL
        worst = 0
        while True:
            before = time.monotonic()
            await asyncio.sleep(0.5)
            worst = max(worst, int((time.monotonic() - before - 0.5) * 1000))
            if time.monotonic() >= next_save:
                self.recent_delay_ms = worst
                self.peak_cpu = max(self.peak_cpu, self.cpu_percent())
                self.worst_delay_ms = max(self.worst_delay_ms, worst)
                # Free hosts have slow disks, so writing must not hold up everything else.
                await asyncio.to_thread(self._save, False)
                worst = 0
                before = time.monotonic()
                next_save = time.monotonic() + self.INTERVAL

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        self._save(clean=True)
        if self._crash_file is not None:
            faulthandler.disable()
            self._crash_file.close()
            self._crash_file = None
