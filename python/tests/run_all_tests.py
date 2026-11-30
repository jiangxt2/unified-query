"""
测试运行器
支持 --unit（仅单测）、--integration（仅 IT）、默认全部
"""
import sys

import pytest

if __name__ == "__main__":
    args = ["../tests/", "-v", "--tb=short"]

    if "--integration" in sys.argv:
        args.append("-m")
        args.append("integration")
    elif "--unit" in sys.argv:
        args.append("-m")
        args.append("not integration")

    sys.exit(pytest.main(args))
