/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_circuit.h>

extern int crisp_via_program(void);

int main(void)
{
    crisp_w65c22_circuit_init();
    return crisp_via_program();
}
