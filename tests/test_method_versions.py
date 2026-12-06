"""修复成交及回测模型后，旧研究与影子验证不能继续充当当前证据。"""
import copy
import os
import sys
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import assess
import common


class MethodVersionTests(unittest.TestCase):
    def test_old_execution_evidence_is_rejected(self):
        cfg = {"symbol": "BTC-USDT-SWAP", "grid": {"grid_count": 10},
               "sentiment": {"enabled": False}, "optimize": {"grid_counts": [10, 20]}}
        with patch.object(common, "EXEC_VERSION", common.EXEC_VERSION - 1):
            old_fp = common.strategy_fingerprint(cfg)
            old_methods = {k: common.method_fingerprint(k, cfg) for k in common.METHOD_VERSION}
        self.assertNotEqual(old_fp, common.strategy_fingerprint(cfg))
        for kind in ("backtest", "optimize"):
            self.assertNotEqual(old_methods[kind], common.method_fingerprint(kind, cfg))
            evidence = {"created": time.strftime("%Y-%m-%d %H:%M:%S"), "symbol": cfg["symbol"],
                        "fingerprint": old_fp, "method": old_methods[kind]}
            self.assertIsNotNone(assess.evidence_problem(kind, evidence, cfg))
        self.assertEqual(old_methods["factors"], common.method_fingerprint("factors", cfg))

    def test_credentials_and_runtime_do_not_reset_evidence(self):
        cfg = {"symbol": "BTC-USDT-SWAP", "grid": {"grid_count": 10}}
        changed = copy.deepcopy(cfg)
        changed.update(api={"demo": {"key": "test-only"}}, run={"on_signal": "cancel"},
                       optimize={"grid_counts": [10, 20]})
        self.assertEqual(common.strategy_fingerprint(cfg), common.strategy_fingerprint(changed))
        self.assertEqual(common.method_fingerprint("backtest", cfg), common.method_fingerprint("backtest", changed))
        self.assertNotEqual(common.method_fingerprint("optimize", cfg), common.method_fingerprint("optimize", changed))


if __name__ == "__main__":
    unittest.main()
