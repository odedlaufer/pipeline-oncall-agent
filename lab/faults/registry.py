"""All available faults, by fault_id."""

from __future__ import annotations

from lab.faults.base import Fault
from lab.faults.code_regression import StagingColumnRename, TripIdSimplified, ZoneIdNarrowed
from lab.faults.contract import PaymentTypeCodeBreak
from lab.faults.dependency import DbtVersionPin
from lab.faults.dq import DuplicateRows, NullSpike
from lab.faults.missing import MissingDelivery, TruncatedDelivery
from lab.faults.orchestration import MissingPool
from lab.faults.permissions import LandingPermissionRevoked
from lab.faults.rate_limit import ZoneApiQuotaCut
from lab.faults.resources import MemoryCap
from lab.faults.schema_change import (
    UpstreamColumnDropped,
    UpstreamColumnRename,
    UpstreamTypeChange,
)

REGISTRY: dict[str, type[Fault]] = {
    cls.fault_id: cls
    for cls in (
        UpstreamColumnRename,
        DuplicateRows,
        NullSpike,
        MissingDelivery,
        StagingColumnRename,
        DbtVersionPin,
        LandingPermissionRevoked,
        MemoryCap,
        MissingPool,
        PaymentTypeCodeBreak,
        ZoneApiQuotaCut,
        ZoneIdNarrowed,
        TripIdSimplified,
        UpstreamColumnDropped,
        UpstreamTypeChange,
        TruncatedDelivery,
    )
}
