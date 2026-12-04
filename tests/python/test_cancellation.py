"""Stopping a notebook must not leave its query worker running indefinitely."""

import subprocess
import sys

from pfbench.experiments import _stop_worker


def test_interrupt_reaps_a_running_worker():
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        _stop_worker(process)
        assert process.poll() is not None
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=3)
