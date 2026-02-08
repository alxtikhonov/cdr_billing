import pytest

from cdr_billing.parsers.medio import MedioParser
from cdr_billing.parsers.registry import get_parser, sniff_format
from cdr_billing.parsers.sonus import SonusParser


def test_get_parser_returns_correct_type():
    assert isinstance(get_parser("medio"), MedioParser)
    assert isinstance(get_parser("SONUS"), SonusParser)


def test_get_parser_unknown_raises():
    with pytest.raises(ValueError):
        get_parser("nortel")


def test_sniff_format_sonus():
    assert sniff_format("GlobalCallID,CallId,IngressPeer,...") == "sonus"


def test_sniff_format_medio():
    assert sniff_format("10|CALL-1|C1|C2|1|2|3|4|5|6|7|8|9|10") == "medio"


def test_sniff_format_unknown():
    assert sniff_format("this is not a cdr") is None
    assert sniff_format("") is None
