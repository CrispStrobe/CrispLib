/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stddef.h>
#include <crisp/circuit.h>
#include <crisp/circuit_api.h>

static int seen[5], count, fail_at;

int clcircuit(int service, int a, int b, int c, int d)
{
    seen[0] = service;
    seen[1] = a;
    seen[2] = b;
    seen[3] = c;
    seen[4] = d;
    return ++count == fail_at ? -3 : 0;
}

int main(void)
{
    assert(cleepromwritebyte(19, 18, 80, 7, 91) == 0);
    assert(seen[0] == CL_CIRCUIT_EEPROM_WRITE && seen[1] == 2450 &&
        seen[2] == 80 && seen[3] == 7 && seen[4] == 91);
    assert(cleepromwritebyte(19, 128, 80, 7, 91) == -1);
    assert(cleepromreadbyte(-1, 18, 80, 7) == -1);
    assert(cloledpagewrite(19, 18, 60, 7, 128, 1) == -1);
    assert(count == 1);

    assert(clmatrixrow(7, 165) == 0);
    assert(seen[0] == CL_CIRCUIT_MATRIX_WRITE && seen[1] == 8 && seen[2] == 165);
    assert(clmpu6050gyrozbyte(1) == 0);
    assert(seen[0] == CL_CIRCUIT_SENSOR_BYTE && seen[1] == 6 && seen[2] == 1);
    assert(clmotorbrake(9349) == 0);
    assert(seen[0] == CL_CIRCUIT_L293D_COMMAND && seen[1] == 9349 && seen[2] == 3);

    fail_at = count + 2;
    assert(cllcd16text("abc", 3) == -3);
    assert(count == fail_at && seen[0] == CL_CIRCUIT_LCD_PUT && seen[1] == 'b');
    assert(cllcd16text(NULL, 1) == -1);
    assert(cllcd16text(NULL, 0) == 0);
    assert(cloledtext(126, 61, 1, "XY", 2) == 0);
    assert(count == fail_at + 1 && seen[0] == CL_CIRCUIT_OLED_GLYPH &&
        seen[1] == 126 && seen[2] == 61 && seen[4] == 'X');
    return 0;
}
