"""All available faults, by fault_id."""

from __future__ import annotations

from lab.faults.base import Fault
from lab.faults.schema_change import UpstreamColumnRename

REGISTRY: dict[str, type[Fault]] = {cls.fault_id: cls for cls in (UpstreamColumnRename,)}
