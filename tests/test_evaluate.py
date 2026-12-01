import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ai"))
import evaluate as ev  # noqa: E402


def test_auc_by_hand():
    y = pd.Series([True, True, False, False])
    assert ev.auc(pd.Series([0.9, 0.8, 0.2, 0.1]), y) == 1.0          # every reverted edit above every kept one
    assert ev.auc(pd.Series([0.1, 0.2, 0.8, 0.9]), y) == 0.0
    assert ev.auc(pd.Series([0.9, 0.2, 0.8, 0.1]), y) == 0.75         # 3 of 4 (reverted, kept) pairs in order
    assert ev.auc(pd.Series([0.5, 0.5, 0.5, 0.5]), y) == 0.5          # ties count half


def test_precision_at_top_fraction():
    y = pd.Series([True, False, True, False, False, False, False, False, False, False])
    s = pd.Series([0.9, 0.8, 0.7, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1])
    assert ev.precision_at(s, y, 0.2) == 0.5                            # top 2: one reverted
    assert ev.precision_at(s, y, 0.3) == pytest.approx(2 / 3)
