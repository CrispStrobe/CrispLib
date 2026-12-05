#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_stack_probe import measure_stack

if __name__ == '__main__':
    measure_stack('base64_encode', expected=b'')
