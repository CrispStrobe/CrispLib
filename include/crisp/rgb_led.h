/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RGB_LED_H
#define CRISP_RGB_LED_H

/* Convert 0..255 intensity and brightness to 0..255 electrical duty.
 * The polarity argument is zero for common cathode, one for common anode. */
unsigned char crisp_rgb_duty(unsigned char intensity, unsigned char brightness,
                             int common_anode);

#endif
