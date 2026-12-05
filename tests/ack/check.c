/* SPDX-License-Identifier: MIT */
#include <stdio.h>

/* CP/M exposes the guest console as its result channel. Reuse the C tests. */
#define main check_contract
#include "../c/crc16.c"
#undef main

int main(void)
{
    int status = check_contract();
    puts(status == 0 ? "CRC16 OK" : "CRC16 FAILED");
    return status;
}
