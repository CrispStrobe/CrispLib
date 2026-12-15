/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_LANGUAGE_H
#define CRISP_UNO_KIT_LANGUAGE_H

/* Flat integer API shared by CrispBASIC and Pascal. This board provider
 * uses A4/A5 for I2C and the documented 74HC595/5461AS pin map. */
int clkitwait(int milliseconds);
int clkitput(int octet);
int clkitprint(int value);
int clqmi8658cbegin(int address);
int clqmi8658cconfigure(int address, int accel_g, int gyro_dps, int rate, int accel_filter, int gyro_filter);
int clqmi8658csample(void);
int clqmi8658cbyte(int field, int high);
int clqmi8658cend(void);
int clds1307read(void);
int clds1307field(int field);
int clds1307set(int year, int month, int day, int hour, int minute, int second);
int clds1307running(void);
int clds1307ramread(int offset);
int clds1307ramwrite(int offset, int byte);
int clds1307squarewave(int mode);
int clshift595begin(void);
int clshift595write(int byte);
int clsevensegmentbegin(int common_anode, int digit_active_high);
int clsevensegmentnumber(int value, int decimals, int leading_zeroes);
int clsevensegmentpattern(int digit, int pattern);
int clsevensegmentbrightness(int percent);
int clsevensegmentrefresh(void);
int clsevensegmentclear(void);

#endif
