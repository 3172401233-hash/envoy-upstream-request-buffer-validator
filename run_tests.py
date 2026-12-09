"""Run the full validator suite: unit, integration, restart, performance."""

import sys
import unittest

if __name__ == "__main__":
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    for module in (
        "tests.test_buffer_pool",
        "tests.test_proxy_integration",
        "tests.test_restart",
        "tests.test_performance",
    ):
        suite.addTests(loader.loadTestsFromName(module))
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
