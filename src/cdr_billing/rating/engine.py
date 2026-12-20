"""Rating engine: turns a NormalizedCDR into a RatedCDR.

Billing rules applied (fairly standard wholesale VoIP conventions):

* Only ``ANSWERED`` calls are billed; everything else is rated at zero
  charge (but still prefix-matched, so unanswered-call reporting can still
  break traffic down by destination/country).
* The billable duration is floored at ``min_duration_sec`` and then rounded
  *up* to the next multiple of ``increment_sec`` (e.g. 6/6 billing: first
  6 seconds minimum, billed in 6-second increments thereafter).
* All money math is done in integer micros (see ``models.py`` docstring)
  with round-half-up division, never floats.
"""
from __future__ import annotations

from cdr_billing.errors import NoRouteFoundError
from cdr_billing.models import CallDisposition, NormalizedCDR, RatedCDR
from cdr_billing.rating.rate_table import RateTable


class RatingEngine:
    def __init__(self, rate_table: RateTable, default_currency: str = "USD"):
        self.rate_table = rate_table
        self.default_currency = default_currency

    def rate(self, cdr: NormalizedCDR) -> RatedCDR:
        entry = self.rate_table.match(
            cdr.destination_number, cdr.term_carrier, cdr.start_time.date()
        )
        if entry is None:
            raise NoRouteFoundError(cdr.destination_number, cdr.term_carrier)

        increment = max(1, entry.increment_sec)

        if cdr.disposition == CallDisposition.ANSWERED.value:
            raw_seconds = max(cdr.duration_sec, entry.min_duration_sec)
            billed_seconds = ((raw_seconds + increment - 1) // increment) * increment
            minute_charge_micros = (
                billed_seconds * entry.rate_micros_per_min + 30
            ) // 60
            connect_fee_micros = entry.connect_fee_micros
            charge_micros = connect_fee_micros + minute_charge_micros
        else:
            billed_seconds = 0
            connect_fee_micros = 0
            charge_micros = 0

        return RatedCDR(
            cdr=cdr,
            matched_prefix=entry.prefix,
            rate_micros_per_min=entry.rate_micros_per_min,
            increment_sec=entry.increment_sec,
            min_duration_sec=entry.min_duration_sec,
            billed_seconds=billed_seconds,
            connect_fee_micros=connect_fee_micros,
            charge_micros=charge_micros,
            currency=entry.currency or self.default_currency,
            term_peer="",
            cost_micros_per_min=0,
            cost_micros=0,
            margin_micros=0,
        )
