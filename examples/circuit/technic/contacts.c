/* SPDX-License-Identifier: MIT */
#include "crisp/circuit_api.h"
#include "crisp/technic.h"
#include "crisp/rp2040_circuit.h"

static int write_pin(void *context, int pin, int level)
{
    (void)context;
    return clgpiowrite(pin, level);
}

int main(void)
{
    if (crisp_rp2040_circuit_init() || clgpiooutput(4) || clgpiooutput(5))
        return 1;
    if (crisp_technic_contact(write_pin, 0, 4, 5, 0))
        return 1;
    if (crisp_technic_contact(write_pin, 0, 4, 5, 3))
        return 1;
    cldelayms(300);
    return crisp_technic_contact(write_pin, 0, 4, 5, 0);
}
