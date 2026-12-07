/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_CIRCUIT_BACKEND_H
#define CRISP_RP2040_CIRCUIT_BACKEND_H

int crisp_rp2040_clock_init(void);
int crisp_rp2040_gpio_service(int service, int a, int b, int c, int d);

#endif
