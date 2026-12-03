"""Collateral requirements from already-read venue rules, never target leverage."""
from dataclasses import dataclass
from decimal import Decimal


def margin_fraction(value, *, scale=1):
    """Unknown or unusable rules retain the historical one-times requirement."""
    if isinstance(value, bool) or value in (None, ''):
        return Decimal(1)
    try:
        fraction = Decimal(str(value)) / Decimal(str(scale))
        return fraction if fraction.is_finite() and 0 < fraction <= 1 else Decimal(1)
    except (ValueError, ArithmeticError):
        return Decimal(1)


@dataclass(frozen=True)
class EntryMargin:
    fraction: Decimal = Decimal(1)
    cost_bps: Decimal = Decimal(0)
    source: str = 'one_x_fallback'

    def __post_init__(self):
        if isinstance(self.fraction, bool) or isinstance(self.cost_bps, bool):
            raise ValueError('账户保证金预算依据无效，首腿未提交')
        try:
            fraction, costs = Decimal(str(self.fraction)), Decimal(str(self.cost_bps))
        except (ValueError, ArithmeticError):
            raise ValueError('账户保证金预算依据无效，首腿未提交') from None
        if (not fraction.is_finite() or not 0 < fraction <= 1 or
                not costs.is_finite() or costs < 0):
            raise ValueError('账户保证金预算依据无效，首腿未提交')
        object.__setattr__(self, 'fraction', fraction)
        object.__setattr__(self, 'cost_bps', costs)

    @property
    def per_notional(self):
        # Existing fee/price protection remains in collateral units. Only the
        # initial-margin component changes; no new trading budget is added.
        return self.fraction + self.cost_bps / 10000

    def required(self, notional):
        return Decimal(str(notional)) * self.per_notional
