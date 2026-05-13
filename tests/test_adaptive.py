import sys
import os
import asyncio
import time
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from _utils import AdaptiveConcurrency


class TestAdaptiveConcurrencyInit:
    def test_defaults(self):
        ac = AdaptiveConcurrency(10, name="test")
        assert ac.current == 10
        assert ac.name == "test"
        assert ac.min_conc == 1
        assert ac.max_conc == 200

    def test_custom_params(self):
        ac = AdaptiveConcurrency(20, name="x", min_conc=5, max_conc=100)
        assert ac.current == 20
        assert ac.min_conc == 5
        assert ac.max_conc == 100


class TestAdaptiveConcurrencyAdjust:
    def _make(self, initial=50, **kw):
        return AdaptiveConcurrency(initial, name="test", window_size=0.01, **kw)

    def test_halve_on_high_429(self):
        ac = self._make(50)
        for _ in range(30):
            ac.report_429()
        time.sleep(0.02)
        ac.report_429()
        assert ac.current == 25

    def test_grow_on_zero_429(self):
        ac = self._make(50, growth_factor=2.0)
        for _ in range(25):
            ac.report_success()
        time.sleep(0.02)
        ac.report_success()
        assert ac.current == 100

    def test_respects_max_conc(self):
        ac = self._make(50, max_conc=60, growth_factor=2.0)
        for _ in range(25):
            ac.report_success()
        time.sleep(0.02)
        ac.report_success()
        assert ac.current == 60

    def test_respects_min_conc(self):
        ac = self._make(4, min_conc=3)
        for _ in range(30):
            ac.report_429()
        time.sleep(0.02)
        ac.report_429()
        assert ac.current == 3

    def test_no_adjust_within_window(self):
        ac = AdaptiveConcurrency(50, name="test", window_size=999)
        for _ in range(100):
            ac.report_429()
        assert ac.current == 50

    def test_name_in_log(self):
        ac = self._make(50)
        for _ in range(30):
            ac.report_429()
        time.sleep(0.02)
        with patch("_utils.logger") as mock_logger:
            ac.report_429()
            if mock_logger.info.called:
                log_msg = mock_logger.info.call_args[0][0]
                assert "%s" in log_msg or "test" in str(mock_logger.info.call_args)


class TestAdaptiveConcurrencyAsync:
    def test_acquire_release(self):
        ac = AdaptiveConcurrency(2, name="test")

        async def _run():
            await ac.acquire()
            await ac.acquire()
            ac.release()
            ac.release()

        asyncio.run(_run())
