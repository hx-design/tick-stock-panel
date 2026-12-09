"""断板反包严格 — 连板≥2后断板1-2个交易日, 当日涨停反包（观察池，与放量涨停主池并行 A/B）

2026-12-09 设立: 主池 broken_board_recovery 实为"放量涨停"(无形态约束), 本策略补齐
原描述的严格断板形态用于并行观察。历史研究口径下信号约 2.3 只/信号日,
样本期望劣于主池(见 record/gupiao/tsp-selection-optimization-20261209.md), 仅作对照, 不作主池。
"""

import numpy as np

from app.backtest.matrix import (
    MarketDataMatrix,
    SignalMatrix,
    make_signal_matrix,
    matrix_feature,
)
from app.backtest.matrix import (
    valid_shift as shift,
)

META = {
    "id": "strict_board_recovery",
    "name": "断板反包严格",
    "description": "连板≥2后断板1-2个交易日, 当日涨停反包（严格形态观察池, 非主池）",
    "tags": ["涨停", "反包", "观察"],
    "asset_types": ["stock"],
    "timeframes": ["1d"],
    "params": [
        {"id": "min_boards", "label": "连板数下限", "type": "int", "default": 2, "min": 2, "max": 10, "step": 1},
        {"id": "require_limit_up", "label": "反包日要求涨停", "type": "bool", "default": True},
    ],
    "scoring": {"change_pct": 0.4, "vol_ratio_5d": 0.3, "momentum_5d": 0.3},
    "order_by": "score",
    "descending": True,
    "limit": 100,
}

EXECUTION_BACKEND = "matrix_native"
ENTRY_SIGNALS = ["signal_limit_up"]
EXIT_SIGNALS = ["signal_ma5_breakdown_2d"]
STOP_LOSS = -0.06
MAX_HOLD_DAYS = 5


class StrictBoardRecoveryMatrixStrategy:
    def required_fields(self) -> frozenset[str]:
        return frozenset({"close", "volume", "raw_close", "consecutive_limit_ups"})

    def required_warmup_bars(self, params: dict) -> int:
        del params
        return 60

    def compute_signals(self, market: MarketDataMatrix, params: dict) -> SignalMatrix:
        lu = market.limit_up_locked.astype(bool)
        lu_f = market.limit_up_locked.astype(np.float32)
        # 连板数直接取面板列 (与 enriched consecutive_limit_ups 同源), 不再手搓 streak。
        cons = np.asarray(market.field("consecutive_limit_ups"), dtype=np.float32)
        min_boards = float(params.get("min_boards", 2))

        broke_1 = np.nan_to_num(shift(lu_f, 1), nan=1.0) < 0.5
        broke_2 = np.nan_to_num(shift(lu_f, 2), nan=1.0) < 0.5
        cons_2ago = np.nan_to_num(shift(cons, 2), nan=0.0)
        cons_3ago = np.nan_to_num(shift(cons, 3), nan=0.0)

        shape_1d = (cons_2ago >= min_boards) & broke_1
        shape_2d = (cons_3ago >= min_boards) & broke_2 & broke_1

        entry = shape_1d | shape_2d
        if params.get("require_limit_up", True):
            entry &= lu

        ma5 = matrix_feature(market, "ma5")
        exit_ = (market.close < ma5) & (
            np.nan_to_num(shift(market.close, 1)) < np.nan_to_num(shift(ma5, 1))
        )
        return make_signal_matrix(
            market.shape,
            entry=entry.astype(np.uint8),
            exit=exit_.astype(np.uint8),
            entry_signal_code=np.where(entry, 0, -1).astype(np.int16),
            exit_signal_code=np.where(exit_, 0, -1).astype(np.int16),
            entry_signal_ids=("signal_limit_up",),
            exit_signal_ids=("signal_ma5_breakdown_2d",),
        )


MATRIX_STRATEGY = StrictBoardRecoveryMatrixStrategy()
