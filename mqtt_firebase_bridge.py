  """
  MQTT to Firebase Bridge - Runs on Railway.app (free)
  """

  import json
  import time
  import paho.mqtt.client as mqtt
  import requests

  MQTT_BROKER = "node02.myqtthub.com"
  MQTT_PORT = 1883
  MQTT_USER = "mohammedahmed"
  MQTT_PASSWORD = "mohammedahmed"
  MQTT_TOPIC = "water/reading"

  FIREBASE_URL = "https://water-quality-iot-77860-default-rtdb.asia-southeast1.firebasedatabase.app"


  def on_connect(client, userdata, flags, reason_code, properties):
      """Callback for paho-mqtt 2.0 (5 arguments)"""
      if reason_code == 0:
          print(f"[MQTT] Connected to {MQTT_BROKER}")
          client.subscribe(MQTT_TOPIC)
          print(f"[MQTT] Subscribed to: {MQTT_TOPIC}")
      else:
          print(f"[MQTT] Connection failed: {reason_code}")


  def on_disconnect(client, userdata, flags, reason_code, properties):
      """Callback for paho-mqtt 2.0 (5 arguments)"""
      print(f"[MQTT] Disconnected, will reconnect...")


  def on_message(client, userdata, msg):
      try:
          data = json.loads(msg.payload.decode())
          reading_id = data.get('reading_id', 'unknown')

          response = requests.post(
              f"{FIREBASE_URL}/readings.json",
              json=data,
              timeout=10
          )

          if response.status_code == 200:
              print(f"[OK] Reading {reading_id} saved to Firebase")
          else:
              print(f"[ERROR] Reading {reading_id}: {response.status_code}")

      except Exception as e:
          print(f"[ERROR] {e}")


  def main():
      print("=" * 50)
      print("MQTT to Firebase Bridge")
      print("=" * 50)

      client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
      client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
      client.on_connect = on_connect
      client.on_disconnect = on_disconnect
      client.on_message = on_message

      while True:
          try:
              client.connect(MQTT_BROKER, MQTT_PORT, 60)
              client.loop_forever()
          except Exception as e:
              print(f"[ERROR] Connection error: {e}")
              print("Retrying in 10 seconds...")
              time.sleep(10)


  if __name__ == "__main__":
      main()
