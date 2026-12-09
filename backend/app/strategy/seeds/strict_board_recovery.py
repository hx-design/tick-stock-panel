"""断板反包候选 — 连板≥2后处于第1-2个断板日的股票（次日竞价确认赌当日反包）

2026-12-09 设立。信号语义: T日收盘时, 该股此前连板≥2 且已断板1-2个交易日,
尚未反包 —— T日入候选池, T+1 竞价确认(高开+量比)后开盘买入, 赌 T+1 当天
涨停反包。不是在反包确认后才给信号(那样买入点已过)。

实现注意: 连板数直接取面板 consecutive_limit_ups 列(与 enriched 同源);
禁止在 compute_signals 里迭代调用 valid_shift —— 会毒化引擎共享矩阵状态
(实测导致全部 matrix 策略 entry 清零, 见 b23c505 提交说明)。

历史研究口径(90日): 候选日均 ~19 只; 次日无过滤均值 -0.7%、涨停反包率 9.6%
—— 候选池本身无 edge, 期望由竞价确认层筛选产生。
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
    "name": "断板反包候选",
    "description": "连板≥2后断板1-2个交易日的候选池(次日竞价确认赌当日反包, 非反包确认后信号)",
    "tags": ["涨停", "反包", "候选池"],
    "asset_types": ["stock"],
    "timeframes": ["1d"],
    "params": [
        {"id": "min_boards", "label": "连板数下限", "type": "int", "default": 2, "min": 2, "max": 10, "step": 1},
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
        # 连板数取面板列(涨停日>0, 非涨停日0); 断板 = 当日连板数为0。
        cons = np.nan_to_num(
            np.asarray(market.field("consecutive_limit_ups"), dtype=np.float32), nan=0.0
        )
        min_boards = float(params.get("min_boards", 2))

        cons_1ago = np.nan_to_num(shift(cons, 1), nan=0.0)
        cons_2ago = np.nan_to_num(shift(cons, 2), nan=0.0)

        # 断板第1天: 昨日连板>=min_boards, 今日断板
        break_day_1 = (cons_1ago >= min_boards) & (cons < 0.5)
        # 断板第2天: 前日连板>=min_boards, 昨日今日均断板
        break_day_2 = (cons_2ago >= min_boards) & (cons_1ago < 0.5) & (cons < 0.5)

        entry = break_day_1 | break_day_2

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
