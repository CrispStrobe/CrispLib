/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_MAX7219_H
#define CRISP_UNO_KIT_MAX7219_H

/* Native Uno R3/classic Nano MAX7219 matrices on D11 (DIN), D13 (CLK)
 * and D10 (LOAD), connected in a daisy chain. Device 0 is nearest DIN.
 * Commands return 0 on success, -1 for invalid arguments or when begin
 * is required, and -2 for a peripheral SPI timeout. Begin again after a
 * timeout because the display contents may be incomplete. */
int clmax7219begin(int devices, int intensity);
int clmax7219devices(void);
int clmax7219brightness(int device, int intensity);
int clmax7219sleep(int device, int enabled);
int clmax7219clear(int device);
int clmax7219row(int device, int index, int pattern);
int clmax7219column(int device, int index, int pattern);
int clmax7219pixel(int device, int y, int x, int on);

#endif
