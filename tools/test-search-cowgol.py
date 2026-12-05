#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from cowgol_replay import Module, ROOT, replay

if __name__ == "__main__":
    replay(Module("crisp.search", ROOT / "c/core/search.c", ROOT / "tests/search-cowgol/lower-bound.cow",
                  "crisp/search.h", "cl_i16_lower_bound", b"lower_bound OK\n"), __file__)
