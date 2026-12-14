! SPDX-License-Identifier: MIT
! Polled applications leave interrupts off and can use all of XRAM for EM.
.sect .text
.define .stacktop
.stacktop = 0x0100
