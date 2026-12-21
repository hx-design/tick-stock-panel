"""盘后管道失败后的当日有限重试链 (12-21 验收③)。

案例: 15:35 管道因数据源网关瞬时 502 失败 → 定时复盘等到超时跳过 → 当日
归档缺失且无后续重试。这里验证: 失败挂载 18:40/19:40 链式重试、重试成功
即止、复盘输入已发布时不重试、重试时段已过不再挂载。
"""
from __future__ import annotations

from datetime import date, datetime

from app.jobs import daily_pipeline

DAY = date(2026, 12, 21)


class _FakeScheduler:
    def __init__(self):
        self.jobs = []

    def add_job(self, func, trigger=None, **kwargs):
        self.jobs.append((func, trigger, kwargs))


def _armed_slots(scheduler):
    return [(job[2]["args"][2], job[1].run_date) for job in scheduler.jobs]


def test_pipeline_failure_arms_first_retry_slot(monkeypatch):
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 15, 36))
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", None)
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task", lambda _: False)
    scheduler = _FakeScheduler()
    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    [(attempt, run_date)] = _armed_slots(scheduler)
    assert attempt == 1 and run_date.hour == 18 and run_date.minute == 40
    assert scheduler.jobs[0][2]["id"] == daily_pipeline._PIPELINE_RETRY_JOB_ID


def test_pipeline_success_or_published_inputs_do_not_arm(monkeypatch):
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 15, 36))
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    scheduler = _FakeScheduler()
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task", lambda _: True)
    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    # 软失败但复盘输入已发布 (核心数据完整): 不为可选阶段重复消耗拉取额度
    inputs = daily_pipeline._ReviewInputs.__new__(daily_pipeline._ReviewInputs)
    inputs.day = DAY
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task", lambda _: False)
    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    assert not scheduler.jobs


def test_retry_chain_advances_only_on_failure_and_is_bounded(monkeypatch):
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 15, 36))
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", None)
    outcomes = [False, False, False]
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task", lambda _: outcomes.pop(0) if outcomes else True)
    scheduler = _FakeScheduler()

    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    assert [a for a, _ in _armed_slots(scheduler)] == [1]

    # 18:40 重试仍失败 → 链式挂下一次; 重试成功 → 不再挂载
    daily_pipeline._pipeline_retry_run(scheduler, lambda: None, 1)
    assert [a for a, _ in _armed_slots(scheduler)] == [1, 2]
    daily_pipeline._pipeline_retry_run(scheduler, lambda: None, 2)
    assert [a for a, _ in _armed_slots(scheduler)] == [1, 2]  # 有界: 无第三次

    success_scheduler = _FakeScheduler()
    daily_pipeline._pipeline_retry_run(success_scheduler, lambda: None, 1)
    assert not success_scheduler.jobs


def test_retry_skips_when_review_inputs_already_ready(monkeypatch):
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 18, 41))
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    inputs = daily_pipeline._ReviewInputs.__new__(daily_pipeline._ReviewInputs)
    inputs.day = DAY
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    ran = []
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task",
                        lambda _: ran.append(True) or False)
    scheduler = _FakeScheduler()
    daily_pipeline._pipeline_retry_run(scheduler, lambda: None, 1)
    # 输入已就绪 (如手动补跑成功): 重试直接跳过, 也不再链式挂载
    assert not ran and not scheduler.jobs


def test_no_retry_armed_when_slots_already_passed(monkeypatch):
    # 管道时段很晚 (如 19:50 失败): 18:40/19:40 均已过, 当日不再重试
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 19, 50))
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", None)
    monkeypatch.setattr(daily_pipeline, "_scheduled_pipeline_task", lambda _: False)
    scheduler = _FakeScheduler()
    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    assert not scheduler.jobs
    # 只剩 19:40 未过时挂第二槽
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 21, 18, 50))
    daily_pipeline._scheduled_pipeline_with_retry(scheduler, lambda: None)
    [(attempt, run_date)] = _armed_slots(scheduler)
    assert attempt == 1 and (run_date.hour, run_date.minute) == (19, 40)
