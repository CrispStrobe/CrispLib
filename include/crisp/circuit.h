/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CIRCUIT_H
#define CRISP_CIRCUIT_H

/* Single entrypoint for small language bindings. All operands and results
 * fit in signed 16-bit integers. Unused arguments must be zero. */
enum crisp_circuit_service {
    CL_CIRCUIT_MODE = 1,      /* pin, mode (0=input, 1=output, 2=pull-up) */
    CL_CIRCUIT_WRITE,         /* pin, level */
    CL_CIRCUIT_READ,          /* pin -> 0 or 1 */
    CL_CIRCUIT_WAIT,          /* milliseconds */
    CL_CIRCUIT_DEBOUNCE,      /* state, logical level, threshold -> new state */
    CL_CIRCUIT_PWM,           /* pin, duty, period ms, cycles */
    CL_CIRCUIT_MOTOR,         /* enable, input A, input B, command */
    CL_CIRCUIT_PCF_READ,      /* scl, sda, address -> 0..255 */
    CL_CIRCUIT_PCF_WRITE,     /* scl, sda, address, octet */
    CL_CIRCUIT_LCD_INIT,      /* scl, sda, address, backlight */
    CL_CIRCUIT_LCD_SEEK,      /* row, column */
    CL_CIRCUIT_LCD_PUT,       /* octet */
    CL_CIRCUIT_LCD_CLEAR
};

int clcircuit(int service, int a, int b, int c, int d);

#endif
