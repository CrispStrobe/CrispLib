#include <CrispLib.h>

// Joystick VRx and VRy go to A0/A1. The thermistor divider goes to A2.
constexpr uint8_t switchPin = 2;

void setup() {
    Serial.begin(9600);
    pinMode(switchPin, INPUT_PULLUP);
}

void loop() {
    const int x = Crisp::joystickAxis(analogRead(A0), 0, 512, 1023, 20);
    const int y = Crisp::joystickAxis(analogRead(A1), 0, 512, 1023, 20);
    const int temperature = Crisp::ntcTemperature(analogRead(A2));
    Serial.print(F("Joystick X / Y (permille): "));
    Serial.print(x);
    Serial.print(F(" / "));
    Serial.print(y);
    Serial.print(F(" | pressed: "));
    Serial.print(digitalRead(switchPin) == LOW);
    if (temperature == CRISP_ANALOG_INVALID) Serial.println(F(" | thermistor out of range"));
    else {
        Serial.print(F(" | temperature C: "));
        Serial.println(temperature / 10.0, 1);
    }
    delay(250);
}
