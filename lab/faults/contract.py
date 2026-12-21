"""Contract violation: the producer starts sending a payment_type code the data contract forbids."""

from __future__ import annotations

from datetime import date

from lab.faults._landing import every_nth, landing_location, rewrite
from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c import data
from lab.lab_c.contract import CONTRACT_PATH
from lab.lab_c.contract import load as load_contract


class PaymentTypeCodeBreak(Fault):
    fault_id = "contract_payment_type_code"
    category = Category.CONTRACT_VIOLATION

    def __init__(self, day: str, code: str | int = 7, fraction: str | float = 0.25) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.code = int(code)
        self.fraction = float(fraction)
        self.nth = every_nth(self.fraction)
        self.contract = load_contract()
        if str(self.code) in self.contract.columns["payment_type"].allowed:
            raise ValueError(f"payment_type {self.code} is allowed by the contract")

    def inject(self, ctx: LabContext) -> GroundTruth:
        n, code = self.nth, self.code
        rewrite(
            ctx.landing_dir,
            self.day,
            lambda src: (
                "SELECT * EXCLUDE (__rn) REPLACE ("
                f"CASE WHEN __rn % {n} = 0 THEN {code} ELSE payment_type END AS payment_type) "
                f"FROM (SELECT *, row_number() OVER () AS __rn FROM {src})"
            ),
        )
        name = f"{self.contract.name} v{self.contract.version}"
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"Producer started sending payment_type code {code}, which data contract {name} "
                f"does not allow, in about {1 / n:.0%} of the trips in the {self.day} delivery"
            ),
            expected_fix=(
                f"Agree code {code} with the producer and add it to the contract "
                f"({CONTRACT_PATH.name}) and downstream mappings, or have the producer stop "
                "sending it; then rerun the day"
            ),
            fixable=True,
            symptom=(
                "ingest_landing fails with ContractViolationError; the day's rejected rows are in "
                f"raw.green_trips_quarantine with reason payment_type={code}"
            ),
            details={"day": self.day, "code": code, "fraction": 1 / n, "contract": name},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
