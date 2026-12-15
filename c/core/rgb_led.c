/* SPDX-License-Identifier: MIT */
#include <crisp/rgb_led.h>

unsigned char crisp_rgb_duty(unsigned char intensity, unsigned char brightness,
                             int common_anode)
{
    unsigned int duty = ((unsigned int)intensity * brightness + 127u) / 255u;
    return (unsigned char)(common_anode ? 255u - duty : duty);
}
