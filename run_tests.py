"""A tiny unittest-based runner (pytest is not installed in this image)."""

from __future__ import annotations

import argparse
import importlib
import sys
import traceback
import unittest


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("modules", nargs="*", default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    parser.add_argument("-k", dest="pattern", default=None)
    args = parser.parse_args(argv)

    modules = args.modules or [
        "tests.test_accounting",
        "tests.test_pointwise",
        "tests.test_moves",
        "tests.test_concurrency",
        "tests.test_crash",
        "tests.test_compare",
    ]
    loader = unittest.TestLoader()
    if args.pattern:
        loader.testNamePatterns = [f"*{args.pattern}*"]
    suite = unittest.TestSuite()
    for name in modules:
        try:
            mod = importlib.import_module(name)
        except ImportError as exc:
            print(f"cannot import {name}: {exc}", file=sys.stderr)
            return 2
        suite.addTests(loader.loadTestsFromModule(mod))
    result = unittest.TextTestRunner(verbosity=2 if args.verbose else 1).run(suite)
    if not result.wasSuccessful():
        for test, tb in result.failures + result.errors:
            print(f"\n=== {test} ===", file=sys.stderr)
            print(tb, file=sys.stderr)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
