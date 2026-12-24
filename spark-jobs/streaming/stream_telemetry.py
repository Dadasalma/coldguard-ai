"""Compatibility wrapper for the canonical ColdGuard IoT pipeline.

The maintained implementation is `bronze_silver_pipeline.py`, which implements
Kafka -> Bronze Delta -> Silver Delta with canonical telemetry mapping,
validation, quarantine, watermark deduplication, and durable checkpoints.
This file is retained so older commands that invoke `stream_telemetry.py`
continue to use the same canonical path instead of the retired direct-to-Silver
schema.
"""

from __future__ import annotations

import runpy
from pathlib import Path

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).with_name("bronze_silver_pipeline.py")), run_name="__main__")
