! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define _crisp_bmp280_decode
.sect .text
_crisp_bmp280_decode:
    in r30, 0x3d
    in r31, 0x3e
    ldd r24, Z+3
    ldd r25, Z+4
    ldd r22, Z+5
    ldd r23, Z+6
    ldd r20, Z+7
    ldd r21, Z+8
    ! Tail-call the AVR GCC compensation service at byte address 0x7000.
    .data2 0x940c, 0x3800
