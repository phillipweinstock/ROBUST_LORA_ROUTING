#!/usr/bin/env python3
"""Simple MQTT monitor for LoRa network traffic."""

import paho.mqtt.client as mqtt
from datetime import datetime

BROKER = "broker.hivemq.com"
PORT = 1883

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"Connected to {BROKER}")
        client.subscribe("robust_lora/#")
        print("Subscribed to robust_lora/#")
        print("\n" + "="*60)
        print("Listening for messages...")
        print("="*60 + "\n")
    else:
        print(f"Connection failed: {rc}")

def on_message(client, userdata, msg):
    timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    topic = msg.topic
    payload = msg.payload.decode('utf-8', errors='replace')
    
    if '/data/' in topic:
        prefix = "[DATA]"
    elif '/control/' in topic:
        prefix = "[CTRL]"
    else:
        prefix = "[MSG] "
    
    print(f"[{timestamp}] {prefix} {topic}")
    print(f"           -> {payload}")
    print()

def main():
    print("\n=== MQTT Monitor ===\n")
    
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    
    try:
        print(f"Connecting to {BROKER}:{PORT}...")
        client.connect(BROKER, PORT, 60)
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n\nStopped")
    except Exception as e:
        print(f"\nError: {e}")

if __name__ == "__main__":
    main()
