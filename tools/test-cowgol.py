#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from cowgol_replay import Module, ROOT, replay

if __name__ == "__main__":
    replay(Module("crisp.crc16", ROOT / "c/core/crc16.c", ROOT / "tests/cowgol/crc16.cow",
                  "crisp/crc16.h", "cl_crc16_byte", b"ffff\n29b1\nc9f4\n"), __file__)
