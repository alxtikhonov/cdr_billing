"""Reference data shared by the synthetic generator and the sample rate
deck / routing table / country table under ``reference/``.

Keeping this in one place means the synthetic traffic the generator
produces and the rate deck the rating engine is tested against always
agree on which carriers and destination prefixes exist.
"""
from __future__ import annotations

# 20 synthetic wholesale carrier / peer codes. The same identifier space is
# used for both origination (orig_carrier) and termination (term_carrier /
# routing peer) -- in a real wholesale switch a "carrier" and a "peer" are
# usually the same account, just referenced from either the buy or sell side.
CARRIERS = [f"CARR-{i:03d}" for i in range(1, 21)]

# (prefix, ISO-ish country label, relative traffic weight)
# Includes a few *more specific* overrides (e.g. "1212" inside "1",
# "44207" inside "44") to exercise longest-prefix-match logic end to end.
DESTINATION_PREFIXES = [
    ("1", "US/CA", 28.0),
    ("1212", "US-NY-Premium", 1.5),
    ("1800", "US-TollFree", 0.5),
    ("44", "UK", 10.0),
    ("44207", "UK-London-Premium", 0.8),
    ("49", "DE", 9.0),
    ("33", "FR", 7.0),
    ("34", "ES", 5.0),
    ("39", "IT", 5.0),
    ("48", "PL", 4.5),
    ("380", "UA", 3.0),
    ("375", "BY", 1.5),
    ("7", "RU/KZ", 6.0),
    ("86", "CN", 6.0),
    ("91", "IN", 6.0),
    ("234", "NG", 2.5),
    ("254", "KE", 1.5),
    ("55", "BR", 4.0),
    ("52", "MX", 3.0),
    ("61", "AU", 2.5),
    ("81", "JP", 2.0),
    ("82", "KR", 1.5),
    ("971", "AE", 1.7),
]

# Source numbers are modeled as NANP-style origination (a US wholesale
# carrier terminating international traffic on behalf of domestic senders).
SOURCE_PREFIX = "1"

# disposition distribution -- roughly an 80% ASR (answer-seizure ratio),
# typical of healthy wholesale VoIP termination traffic.
DISPOSITION_WEIGHTS = {
    "ANSWERED": 80.0,
    "NO_ANSWER": 8.0,
    "BUSY": 6.0,
    "FAILED": 4.0,
    "CONGESTION": 2.0,
}
