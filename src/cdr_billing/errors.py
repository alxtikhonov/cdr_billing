"""Exception hierarchy for the CDR billing pipeline.

Keeping a small, explicit hierarchy makes it possible for the pipeline to
route different failure modes to different quarantine outputs (malformed
input vs. unrateable-but-valid CDRs vs. hard configuration errors) instead
of collapsing everything into a single generic exception.
"""


class CDRBillingError(Exception):
    """Base class for all errors raised by this package."""


class ConfigError(CDRBillingError):
    """Raised when the pipeline configuration is invalid or incomplete."""


class MalformedCDRError(CDRBillingError):
    """Raised by a parser when a raw line cannot be turned into a CDR.

    Attributes:
        reason: A ``MalformedReason`` enum value (kept as ``str`` here to
            avoid a circular import with :mod:`cdr_billing.models`).
        detail: Human readable explanation, safe to log.
        raw_line: The original offending line (may be truncated by caller
            before persisting, to bound quarantine file size).
    """

    def __init__(self, reason: str, detail: str, raw_line: str = ""):
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail
        self.raw_line = raw_line


class NoRouteFoundError(CDRBillingError):
    """Raised by the rating engine when no rate deck entry matches a CDR."""

    def __init__(self, destination: str, carrier: str):
        super().__init__(
            f"no rate deck entry for destination={destination!r} carrier={carrier!r}"
        )
        self.destination = destination
        self.carrier = carrier


class NoPeerAvailableError(CDRBillingError):
    """Raised by the router when no termination peer covers a destination."""

    def __init__(self, destination: str):
        super().__init__(f"no termination peer available for destination={destination!r}")
        self.destination = destination
