! SPDX-License-Identifier: MIT
! The generated BASIC and Logo programs use more than ACK CP/M's 512-byte stack.
.sect .text
.sect .rom
.sect .data
.sect .bss

.sect .bss
.comm crt_sp,2
EXAMPLE_STACK_BYTES = 4096
.comm example_stack,EXAMPLE_STACK_BYTES

.sect .text
.define _main
_main:
    lxi h,0
    dad sp
    shld crt_sp
    lxi sp,example_stack+EXAMPLE_STACK_BYTES
    call _crisp_program_main
    lhld crt_sp
    sphl
    ret
