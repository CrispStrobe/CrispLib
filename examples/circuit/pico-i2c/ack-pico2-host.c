/* SPDX-License-Identifier: MIT */
#include <hardware/sync.h>
#include <pico/stdlib.h>
#include <stdint.h>

extern const uintptr_t crisp_ack_vectors[];

int main(void)
{
    stdio_init_all();
    save_and_disable_interrupts();
    ((void (*)(void))crisp_ack_vectors[1])();
    for (;;)
        tight_loop_contents();
}
