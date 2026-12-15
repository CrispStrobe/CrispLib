#include <CrispLib.h>

// DIN D11, CLK D13, LOAD D12. Connect the first panel's DOUT to the next DIN.
uint8_t extraRows[1][8];
Crisp::Max7219Matrix matrix(11, 13, 12, extraRows);

void setup() {
    Serial.begin(9600);
    matrix.begin();
    matrix.row(0, 0x80);               // Panel 0 is closest to the Uno.
    matrix.row(0, 0x08, 1);
    matrix.pixel(0, 1, true, 1);
    matrix.brightness(2, 1);
    matrix.sleep(true, 1);
    delay(500);
    matrix.sleep(false, 1);
    Serial.println(F("MAX7219 chain ready"));
}

void loop() {}
