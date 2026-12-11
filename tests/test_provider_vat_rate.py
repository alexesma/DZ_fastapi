import pytest

from dz_fastapi.api.autopart import _effective_vat_rate
from dz_fastapi.crud.partner import _vat_rate_is_payer


@pytest.mark.parametrize(
    "rate, expected",
    [(None, None), ("", None), (0, False), ("0.000", False), (5, True), ("22.000", True)],
)
def test_vat_rate_defines_vat_payer(rate, expected):
    assert _vat_rate_is_payer(rate) is expected


@pytest.mark.parametrize(
    "rate, payer, expected",
    [(None, True, 22.0), (None, False, 0.0), (20, False, 0.0), ("7.000", True, 7.0)],
)
def test_effective_vat_rate_needs_vat_payer_flag(rate, payer, expected):
    assert _effective_vat_rate(rate, payer) == expected
