#!/usr/bin/env python3
"""Entry point started by the evaluator's `serve` command (see submission.yaml)."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from harness import serve

if __name__ == "__main__":
    serve()
