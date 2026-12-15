/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_RFID_H
#define CRISP_UNO_KIT_RFID_H

/* Flat integer API for the Uno R3 native kit provider. Hardware SPI uses
 * D11 MOSI, D12 MISO and D13 SCK, with D10 select and D9 reset. Board
 * startup must initialize Timer 1 to 2 MHz before calling begin. */
int clmfrc522begin(void);
int clmfrc522version(void);
/* See crisp_mfrc522_status. Accessors require the most recent poll to have
 * returned CRISP_MFRC522_TAG. Indices are zero-based, ATQA is in wire order,
 * and unavailable data returns CRISP_MFRC522_INVALID. */
int clmfrc522poll(void);
int clmfrc522uidlength(void);
int clmfrc522uidbyte(int index);
int clmfrc522atqabyte(int index);
int clmfrc522sak(void);
int clmfrc522type(void);

#endif
