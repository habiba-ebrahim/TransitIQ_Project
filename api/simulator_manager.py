"""Starts, stops and monitors streaming/producer.py as a background process."""
import os
import re
import signal
import subprocess
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOG_PATH = PROJECT_ROOT / "logs" / "simulator.log"
SENT_RE = re.compile(r"sent=(\d+) duplicates=(\d+) (?:errors|delivery_errors)=(\d+)")


class SimulatorAlreadyRunning(Exception):
    pass


class SimulatorManager:
    def __init__(self):
        self._lock = threading.RLock()
        self._proc = None
        self._log = None
        self._config = None
        self._started_at = None
        self._stopped_by_user = False

    def _running(self):
        return self._proc is not None and self._proc.poll() is None

    def start(self, cfg):
        with self._lock:
            if self._running():
                raise SimulatorAlreadyRunning(f"Simulator is already running (pid {self._proc.pid}). Stop it first.")
            LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            if self._log:
                self._log.close()
            self._log = open(LOG_PATH, "w", encoding="utf-8")
            cmd = [sys.executable, "-u", "-m", "streaming.producer",
                   "--city-id", str(cfg["city_id"]), "--trips", str(cfg["trips"]),
                   "--active", str(cfg["active"]), "--rate", str(cfg["rate"]),
                   "--dup-rate", str(cfg["dup_rate"]), "--late-rate", str(cfg["late_rate"]),
                   "--max-events", str(cfg["max_events"])]
            kwargs = {}
            if os.name == "nt":                       # needed to send CTRL_BREAK later
                kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
            self._proc = subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), stdout=self._log,
                                          stderr=subprocess.STDOUT, **kwargs)
            self._config = dict(cfg)
            self._started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            self._stopped_by_user = False
            return self.status()

    def stop(self):
        with self._lock:
            if not self._running():
                return self.status()
            self._stopped_by_user = True
            proc = self._proc
            try:
                proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
            except Exception:
                proc.terminate()
        try:                                          # wait outside the lock so status calls stay responsive
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(5)
        return self.status()

    def _read_log(self, max_bytes=16000):
        try:
            with open(LOG_PATH, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - max_bytes))
                return f.read().decode("utf-8", errors="replace")
        except FileNotFoundError:
            return ""

    def status(self):
        with self._lock:
            if self._proc is None:
                return {"state": "idle", "pid": None, "config": None, "started_at": None,
                        "events_sent": 0, "duplicates": 0, "delivery_errors": 0,
                        "exit_code": None, "log_tail": []}
            text = self._read_log()
            matches = SENT_RE.findall(text)
            sent, dups, errs = (int(x) for x in matches[-1]) if matches else (0, 0, 0)
            code = self._proc.poll()
            if code is None:
                state = "running" if "Loaded" in text else "starting"
            elif self._stopped_by_user or code == 0:
                state = "stopped" if self._stopped_by_user else "finished"
            else:
                state = "failed"
            return {"state": state, "pid": self._proc.pid, "config": self._config,
                    "started_at": self._started_at, "events_sent": sent, "duplicates": dups,
                    "delivery_errors": errs, "exit_code": code,
                    "log_tail": text.strip().splitlines()[-15:]}


manager = SimulatorManager()