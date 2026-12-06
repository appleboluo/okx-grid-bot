"""测试专用配置：tests/config_test.yaml（v6 原版默认值）。
测试不读用户自己的 config.yaml，这样用户改参数不会改变测试场景，回归结果才能逐位比较。"""
import os
TEST_CFG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config_test.yaml")
