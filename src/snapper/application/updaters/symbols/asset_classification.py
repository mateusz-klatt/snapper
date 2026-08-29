"""Venue-metadata-driven ``asset_type`` classification shared by symbol updaters.

Every symbol updater writes ``symbols.asset_type`` through
``SymbolUpdaterService._upsert_symbol``, which resolves the active row by
``native_symbol`` alone. Kraken Spot, Polygon and Walutomat all publish the
fiat pair ``EUR-USD``, so all three write that single row. Before this module
existed the Kraken Spot updater had no forex branch and labelled every
non-tokenized pair ``crypto``, while the other two labelled the same row
``forex``. Each run therefore closed the previous SCD Type 2 version and
opened a new one, and the row alternated between exactly two payloads
indefinitely.

Two properties remove that failure and both live here:

* One classification vocabulary, so updaters that see the same instrument
  agree on its class instead of each inventing one.
* One arbitration rule, so a weakly-evidenced signal can never relabel a row
  whose class a venue stated outright. Alternation corrupts SCD2 history,
  which makes a stable wrong label strictly better than an oscillating one;
  the rule makes the outcome deterministic regardless of the order the
  updaters run in.

``AssetTypeAuthority`` records where a classification came from, and exactly
one distinction is enforced anywhere in the codebase: ``DECLARED`` may
relabel an existing row and nothing else may. ``DECLARED`` means the venue
states the product class in a dedicated field — Polygon's ``market``, Kraken
Futures' ``tradfi`` flag, Kraken's separate tokenized-asset catalog, or the
scope of a venue that lists one asset class only. ``DERIVED`` means the class
was read off a venue namespace instead, such as Polygon's ``X:``/``C:``/``I:``
ticker prefixes. ``FALLBACK`` means no venue evidence at all and the currency
allow-list below decided. ``DERIVED`` and ``FALLBACK`` are equal before the
arbitration rule and differ only in what the suppression warning reports, so
the members are not ranked against each other and no ``<`` comparison exists.
"""

from dataclasses import dataclass
from enum import Enum
from enum import auto

from snapper.core.types import AssetTypeEnum

FIAT_CURRENCY_CODES: frozenset[str] = frozenset(
    {
        "AUD",
        "CAD",
        "CHF",
        "CZK",
        "DKK",
        "EUR",
        "GBP",
        "HUF",
        "JPY",
        "NOK",
        "PLN",
        "RON",
        "SEK",
        "USD",
    }
)
"""National currency codes quoted by the venues this repository integrates.

Deliberately an allow-list of observed quote and base currencies, not the
whole of ISO 4217: every entry that is also a crypto ticker somewhere would
turn a crypto pair into forex on the fallback tier, and the fallback tier is
the one with no venue evidence to correct it. The seven Kraken Spot fiats
(``USD``, ``EUR``, ``GBP``, ``JPY``, ``CAD``, ``CHF``, ``AUD``) are the codes
Kraken's own ``Z``-prefixed asset ids normalize to; the remainder are the
Walutomat catalog currencies.

``BOB`` is deliberately absent even though the production flip-flop
measurement listed ``BOB-USD``. Polygon's ``C:BOBUSD`` is the Bolivian
boliviano while Kraken's ``BOB-USD`` is a token of the same name, so the two
venues describe different real-world assets under one ``native_symbol``.
Admitting ``BOB`` here would make the Kraken updater assert that its token is
a national currency; leaving it out makes Kraken classify that pair crypto,
lets Polygon's declared ``fx`` win the shared row, and keeps the disagreement
visible in the suppression warning until the identity collision is resolved
by splitting the symbol.
"""


class AssetTypeAuthority(Enum):
    """Where an ``asset_type`` classification came from.

    Not a rank: no comparison operator is defined on these members and none
    is used. The single rule the codebase enforces is a predicate — only
    ``DECLARED`` may relabel a symbol row that already carries a different
    value. ``DERIVED`` and ``FALLBACK`` may populate a row that does not
    exist yet, so a first sighting is still labelled as well as the evidence
    allows, but neither can start an alternation and neither outranks the
    other. They stay separate members because the suppression warning names
    the member, and "a venue namespace said so" and "nothing said anything"
    are different things to read in a log.
    """

    FALLBACK = auto()
    DERIVED = auto()
    DECLARED = auto()


@dataclass(frozen=True)
class SymbolClassification:
    """An ``asset_type`` together with the origin of the evidence."""

    asset_type: AssetTypeEnum
    authority: AssetTypeAuthority


def venue_declared(asset_type: AssetTypeEnum) -> SymbolClassification:
    """Wrap a class the venue states outright.

    Args:
        asset_type: Product class read from an explicit venue field.

    Returns:
        The classification at ``DECLARED`` authority.
    """
    return SymbolClassification(asset_type=asset_type, authority=AssetTypeAuthority.DECLARED)


def venue_derived(asset_type: AssetTypeEnum) -> SymbolClassification:
    """Wrap a class that follows from venue metadata without being stated.

    Args:
        asset_type: Product class inferred from a venue identifier or
            namespace rather than from a dedicated venue field.

    Returns:
        The classification at ``DERIVED`` authority.
    """
    return SymbolClassification(asset_type=asset_type, authority=AssetTypeAuthority.DERIVED)


def _is_fiat_currency(code: str) -> bool:
    """Return whether a normalized currency code is on the fiat allow-list.

    Args:
        code: Normalized currency code such as ``EUR``.

    Returns:
        True when the code names a national currency this project quotes.
    """
    return code.upper() in FIAT_CURRENCY_CODES


def classify_currency_pair(base: str, quote: str) -> SymbolClassification:
    """Classify a spot currency pair as forex or crypto.

    A pair is forex only when BOTH legs are national currencies. A
    fiat-quoted crypto pair (``BTC-USD``) and a crypto-quoted fiat pair
    (``EUR-USDT``) are both crypto, which is why the shipped defect was not
    simply "the quote is USD".

    The normalized currency codes are the only evidence available, so the
    result is always ``FALLBACK``. Kraken Spot, the sole caller, states
    nothing about whether a pair's legs are national currencies: its pair
    feed reports ``aclass_base`` and ``aclass_quote`` as the constant
    ``currency`` for ``XXBT/ZUSD`` and ``ZEUR/ZUSD`` alike. Its raw ``Z``/``X``
    asset ids look like a stronger signal and are not one — every ``Z`` id
    ``KrakenSymbolUpdaterService._normalize_currency`` knows maps to a code on
    the allow-list and every ``X`` id maps to a code off it, so reading them
    would reproduce this function's answer on every input the venue can
    produce while adding a branch nothing could observe.

    Being a pure function of its arguments is what matters instead: two runs
    over the same venue payload produce the same label, so the second opens
    no new SCD2 version, while ``FALLBACK`` keeps the label too weak to
    overwrite one a venue declared.

    Args:
        base: Normalized base currency code.
        quote: Normalized quote currency code.

    Returns:
        The classification at ``FALLBACK`` authority.
    """
    both_fiat = _is_fiat_currency(base) and _is_fiat_currency(quote)
    asset_type = AssetTypeEnum.FOREX if both_fiat else AssetTypeEnum.CRYPTO
    return SymbolClassification(asset_type=asset_type, authority=AssetTypeAuthority.FALLBACK)
