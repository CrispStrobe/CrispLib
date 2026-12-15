// SPDX-License-Identifier: MIT
#include <CrispServo.h>

Crisp::ServoSG90 servo;

static void check(bool valid, int step) {
    if (valid) return;
    Serial.print(F("Servo check failed at step "));
    Serial.println(step);
    for (;;) {}
}

void setup() {
    Serial.begin(115200);
    check(!servo.attached() && servo.readMicroseconds() == -1 && !servo.writeAngle(90), 1);
    check(servo.attach(9) && servo.readMicroseconds() == 1500 && servo.readAngle() == 90, 2);
    delay(70);
    check(servo.writeAngle(0) && servo.readMicroseconds() == 1000, 3);
    delay(45);
    check(servo.setEndpoints(1253, 1701) && servo.readMicroseconds() == 1253, 4);
    delay(45);
    check(servo.writeAngle(90) && servo.readMicroseconds() == 1477, 5);
    delay(45);
    check(servo.writeMicroseconds(1669), 6);
    check(!servo.writeAngle(181) && !servo.writeMicroseconds(1702) &&
          !servo.attach(NUM_DIGITAL_PINS) && !servo.setEndpoints(900, 899) &&
          servo.attached() && servo.readMicroseconds() == 1669, 7);
    delay(45);
    const unsigned long start = micros();
    while (!digitalRead(9) && micros() - start < 40000UL) {}
    check(digitalRead(9) == HIGH, 8);
    servo.detach();
    check(!servo.attached() && digitalRead(9) == LOW && servo.readAngle() == -1, 9);
    delay(45);
    check(servo.attach(8) && servo.readMicroseconds() == 1477, 10);
    delay(65);
    servo.detach();
    check(digitalRead(8) == LOW && digitalRead(9) == LOW, 11);
    Serial.println(F("SG90 smoke passed"));
}

void loop() {}
