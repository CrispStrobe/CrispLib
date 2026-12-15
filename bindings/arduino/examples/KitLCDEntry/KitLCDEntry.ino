#include <CrispLib.h>

// RS, E, D4, D5, D6, D7. Connect LCD R/W to GND.
Crisp::LCD1602 lcd(12, 11, 5, 4, 3, 2);
const uint8_t mark[8] = {0, 4, 14, 31, 14, 4, 0, 0};

void setup() {
    Serial.begin(9600);
    lcd.begin();

    lcd.rightToLeft();
    lcd.setCursor(2, 0);
    lcd.print(F("CBA"));
    lcd.autoscroll();
    lcd.setCursor(3, 1);
    lcd.write('!');
    lcd.createChar(2, mark);

    delay(500);
    lcd.clear();
    lcd.autoscroll(false);
    lcd.leftToRight();
    lcd.setCursor(0, 0);
    lcd.print(F("Ready "));
    lcd.write(static_cast<uint8_t>(2));
    Serial.println(F("LCD entry modes ready"));
}

void loop() {}
