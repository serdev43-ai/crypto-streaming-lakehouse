from __future__ import annotations

from csl.producer.backoff import Backoff
from csl.producer.sequencing import Decision, QuoteSequencer, TradeSequencer


def test_backoff_ceiling_doubles_until_cap_and_resets() -> None:
    upper = Backoff(base_s=1, cap_s=60, rand=lambda _lo, hi: hi)
    assert [upper.next_delay() for _ in range(8)] == [1, 2, 4, 8, 16, 32, 60, 60]
    upper.reset()
    assert upper.next_delay() == 1


def test_backoff_full_jitter_stays_within_bounds() -> None:
    backoff = Backoff(base_s=0.5, cap_s=10)
    for _ in range(50):
        ceiling = backoff.ceiling()
        assert 0 <= backoff.next_delay() <= ceiling <= 10


def test_backoff_survives_huge_attempt_counts() -> None:
    backoff = Backoff(base_s=1, cap_s=60, rand=lambda _lo, hi: hi)
    backoff.attempt = 10_000
    assert backoff.next_delay() == 60


def test_sequence_accepts_contiguous_ids_and_drops_duplicates() -> None:
    seq = TradeSequencer(grace_s=5)
    assert [seq.observe("BTCUSDT", i, 0) for i in (10, 11, 12)] == [Decision.ACCEPT] * 3
    assert seq.observe("BTCUSDT", 12, 0) is Decision.DUPLICATE
    assert seq.observe("BTCUSDT", 11, 0) is Decision.DUPLICATE
    # Symbols are independent sequences.
    assert seq.observe("ETHUSDT", 11, 0) is Decision.ACCEPT


def test_gap_reported_only_after_grace_and_only_once() -> None:
    seq = TradeSequencer(grace_s=5)
    seq.observe("BTCUSDT", 100, 0)
    assert seq.observe("BTCUSDT", 105, 1) is Decision.ACCEPT  # ids 101..104 missing
    assert seq.open_ranges("BTCUSDT") == [(101, 104)]
    assert seq.due_gaps(now=5.9) == []
    (gap,) = seq.due_gaps(now=6.0)
    assert (gap.symbol, gap.first_missing, gap.last_missing, gap.size) == ("BTCUSDT", 101, 104, 4)
    assert seq.due_gaps(now=7.0) == []


def test_late_ids_fill_the_gap_and_split_ranges() -> None:
    """The overlap of two connections: the second one delivers ids the first one skipped."""
    seq = TradeSequencer(grace_s=5)
    seq.observe("BTCUSDT", 1, 0)
    seq.observe("BTCUSDT", 10, 0)
    assert seq.observe("BTCUSDT", 5, 1) is Decision.FILL
    assert seq.open_ranges("BTCUSDT") == [(2, 4), (6, 9)]
    assert seq.observe("BTCUSDT", 5, 1) is Decision.DUPLICATE
    for trade_id in (2, 3, 4, 6, 7, 8, 9):
        assert seq.observe("BTCUSDT", trade_id, 2) is Decision.FILL
    assert seq.open_ranges("BTCUSDT") == []
    assert seq.due_gaps(now=100) == []


def test_reported_ranges_expire_after_retention() -> None:
    seq = TradeSequencer(grace_s=1, retention_s=10)
    seq.observe("BTCUSDT", 1, 0)
    seq.observe("BTCUSDT", 5, 0)
    assert len(seq.due_gaps(now=2)) == 1
    assert seq.observe("BTCUSDT", 3, 3) is Decision.FILL  # still within retention
    seq.due_gaps(now=11)
    assert seq.open_ranges("BTCUSDT") == []
    assert seq.observe("BTCUSDT", 2, 12) is Decision.DUPLICATE


def test_quotes_only_move_forward() -> None:
    quotes = QuoteSequencer()
    assert quotes.is_new("BTCUSDT", 5)
    assert quotes.is_new("BTCUSDT", 9)  # update ids skip: not a gap
    assert not quotes.is_new("BTCUSDT", 9)
    assert not quotes.is_new("BTCUSDT", 7)
    assert quotes.is_new("ETHUSDT", 1)
