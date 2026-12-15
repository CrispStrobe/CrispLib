#include <CrispServo.h>

Crisp::ServoSG90 servo;

void setup() {
    Serial.begin(115200);
    // Leave the horn unloaded on the first run. D9 is the signal pin.
    if (!servo.attach(9, 1100, 1900)) {
        Serial.println(F("Servo attach failed"));
        return;
    }
    delay(250);
    servo.writeAngle(45);
    Serial.print(F("Commanded angle: "));
    Serial.println(servo.readAngle());
    delay(250);
    servo.writeMicroseconds(1700);
    Serial.print(F("Commanded pulse in us: "));
    Serial.println(servo.readMicroseconds());
    delay(250);
    servo.detach();
    Serial.println(F("Servo signal stopped"));
}

void loop() {}
