/* SPDX-License-Identifier: MIT */
#include "crisp/uno_kit.h"

int crisp_stepper_coils(unsigned int phase)
{
    static const unsigned char coils[] = {1, 3, 2, 6, 4, 12, 8, 9};
    return coils[phase & 7];
}

int crisp_quadrature_edge(unsigned int previous, unsigned int current)
{
    static const signed char edges[] = {0, 1, -1, 0, -1, 0, 0, 1, 1, 0, 0, -1, 0, -1, 1, 0};
    if (previous > 3 || current > 3) return 0;
    return edges[previous * 4 + current];
}

int crisp_hcsr04_mm(unsigned long pulse_us)
{
    unsigned long mm;
    if (!pulse_us || pulse_us > 25000UL) return -1;
    mm = (pulse_us * 343UL + 1000UL) / 2000UL;
    return mm >= 20 && mm <= 4000 ? (int)mm : -1;
}

int crisp_dht11_decode(const unsigned char frame[5], int *temperature, int *humidity)
{
    int t, rh;
    if (!frame || !temperature || !humidity) return -1;
    if (((frame[0] + frame[1] + frame[2] + frame[3]) & 255) != frame[4]) return -2;
    if (frame[1] > 9 || (frame[3] & 0x7f) > 9) return -1;
    t = 10 * frame[2] + (frame[3] & 0x7f);
    rh = 10 * frame[0] + frame[1];
    if (t > 800 || rh > 1000) return -1;
    *temperature = (frame[3] & 0x80) ? -t : t;
    *humidity = rh;
    return 0;
}
