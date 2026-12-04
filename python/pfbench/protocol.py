"""One declared measurement protocol for every workload in the current study.

Fifteen repetitions are a fixed project budget, not a universal statistical
standard. We never stop early when a candidate happens to look favorable.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

from .datasets import ROOT


@dataclass(frozen=True)
class MeasurementProtocol:
    name: str
    repeats: int
    warmups: int
    threads: int
    memory_mib: int
    timeout_seconds: float
    seed: int
    strategies: tuple[str, ...]
    bootstrap_resamples: int
    bootstrap_confidence: float
    practical_gain_fraction: float

    def snapshot(self) -> dict:
        """JSON-compatible values frozen before either workload starts."""
        values = asdict(self)
        values["strategies"] = list(self.strategies)
        return values

    def signature(self) -> str:
        payload = json.dumps(self.snapshot(), sort_keys=True).encode()
        return hashlib.sha256(payload).hexdigest()


def load_protocol(path: Path | None = None) -> MeasurementProtocol:
    values = json.loads((path or ROOT / "configs/experiment.json").read_text())
    values["strategies"] = tuple(values["strategies"])
    protocol = MeasurementProtocol(**values)
    if any(
        getattr(protocol, key) < 1
        for key in ["repeats", "threads", "memory_mib", "bootstrap_resamples"]
    ):
        raise ValueError("Measurement counts and resource budgets must be positive")
    if protocol.warmups < 0 or protocol.timeout_seconds <= 0:
        raise ValueError("Warmups must be nonnegative and timeout positive")
    if not 0 < protocol.bootstrap_confidence < 1 or not 0 < protocol.practical_gain_fraction < 1:
        raise ValueError("Confidence and practical gain must be between zero and one")
    if not protocol.strategies or len(set(protocol.strategies)) != len(protocol.strategies):
        raise ValueError("Protocol strategies must be nonempty and unique")
    return protocol


PROTOCOL = load_protocol()
