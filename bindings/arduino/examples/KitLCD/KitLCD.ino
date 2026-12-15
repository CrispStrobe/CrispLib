#include <CrispLib.h>

// RS, E, D4, D5, D6, D7. Connect LCD R/W to GND.
Crisp::LCD1602 lcd(12, 11, 5, 4, 3, 2);

void setup() {
    lcd.begin();
    lcd.print(F("CrispLib on Uno"));
}

void loop() {
    lcd.setCursor(0, 1);
    lcd.print(millis() / 1000);
    lcd.print(F(" seconds"));
    delay(1000);
}
