/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <crisp/uno_kit_eeprom.h>

/* Build with the native kit startup. The last four EEPROM bytes are reserved
 * for this exercise. Open the serial monitor at 9600 baud. */
int crisp_avr_program(void)
{
    const unsigned char record[] = {41, 255, 7, 126};
    unsigned char restored[sizeof record];
    int size = clunoeepromlength(), base = size - (int)sizeof record;
    int status, completed, i;
    printf("Empty %d\n", crisp_uno_eeprom_read_block(size, 0, 0, 0));
    printf("Missing %d\n", crisp_uno_eeprom_update_block(base, 0, sizeof record, 0));
    printf("Outside %d\n", crisp_uno_eeprom_update_block(size - 1, record, 2, 0));
    status = crisp_uno_eeprom_update_block(base, record, sizeof record, &completed);
    printf("Changed %d\nWritten prefix %d\n", status, completed);
    if (status < 0) return 1;
    status = crisp_uno_eeprom_read_block(base, restored, sizeof restored, &completed);
    printf("Read %d\nRead prefix %d\n", status, completed);
    for (i = 0; i < (int)sizeof restored; ++i)
        printf("%d\n", i < completed ? (int)restored[i] : -1);
    if (status < 0) return 1;
    status = crisp_uno_eeprom_update_block(base, restored, sizeof restored, 0);
    printf("Unchanged %d\n", status);
    return status < 0;
}
