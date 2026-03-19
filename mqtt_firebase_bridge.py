import json
import time
import uuid
import threading
from collections import deque
import paho.mqtt.client as mqtt
import requests

# =========================
# CONFIGURATION
# =========================
MQTT_BROKER = "node02.myqtthub.com"
MQTT_PORT = 1883
MQTT_USER = "mohammedahmed"
MQTT_PASSWORD = "mohammedahmed"
MQTT_CLIENT_ID = f"railway-bridge-{uuid.uuid4().hex[:8]}"
MQTT_TOPIC = "water/reading"

FIREBASE_URL = "https://water-quality-iot-77860-default-rtdb.asia-southeast1.firebasedatabase.app"

# Retry settings
MAX_RETRIES = 5
INITIAL_RETRY_DELAY = 1  # seconds
MAX_RETRY_DELAY = 60  # seconds
REQUEST_TIMEOUT = 30  # seconds

# Message queue for reliability
message_queue = deque(maxlen=1000)  # Buffer up to 1000 messages
queue_lock = threading.Lock()

# Stats tracking
stats = {
    "received": 0,
    "sent_ok": 0,
    "send_failed": 0,
    "retries": 0
}


def send_to_firebase(data, retries=0):
    """Send data to Firebase with retry logic and exponential backoff."""
    reading_id = data.get('reading_id', 'unknown')

    for attempt in range(MAX_RETRIES):
        try:
            response = requests.post(
                f"{FIREBASE_URL}/readings.json",
                json=data,
                timeout=REQUEST_TIMEOUT,
                headers={"Content-Type": "application/json"}
            )

            if response.status_code == 200:
                stats["sent_ok"] += 1
                print(f"[OK] Reading {reading_id} saved to Firebase (attempt {attempt + 1})")
                return True
            else:
                print(f"[WARN] Reading {reading_id}: HTTP {response.status_code} (attempt {attempt + 1})")

        except requests.exceptions.Timeout:
            print(f"[WARN] Reading {reading_id}: Timeout (attempt {attempt + 1})")
        except requests.exceptions.ConnectionError:
            print(f"[WARN] Reading {reading_id}: Connection error (attempt {attempt + 1})")
        except Exception as e:
            print(f"[WARN] Reading {reading_id}: {type(e).__name__}: {e} (attempt {attempt + 1})")

        # Exponential backoff before retry
        if attempt < MAX_RETRIES - 1:
            delay = min(INITIAL_RETRY_DELAY * (2 ** attempt), MAX_RETRY_DELAY)
            stats["retries"] += 1
            print(f"[RETRY] Waiting {delay}s before retry...")
            time.sleep(delay)

    # All retries failed - queue for later
    stats["send_failed"] += 1
    print(f"[FAILED] Reading {reading_id}: All {MAX_RETRIES} attempts failed, queuing for later")
    return False


def process_queue():
    """Background thread to process queued messages."""
    while True:
        time.sleep(30)  # Check queue every 30 seconds

        if len(message_queue) == 0:
            continue

        print(f"[QUEUE] Processing {len(message_queue)} queued messages...")

        # Process up to 10 messages at a time
        processed = 0
        while processed < 10 and len(message_queue) > 0:
            with queue_lock:
                if len(message_queue) == 0:
                    break
                data = message_queue.popleft()

            if send_to_firebase(data):
                processed += 1
            else:
                # Put back in queue if still failing
                with queue_lock:
                    message_queue.appendleft(data)
                print("[QUEUE] Firebase still unavailable, will retry later")
                break

        if processed > 0:
            print(f"[QUEUE] Successfully sent {processed} queued messages")


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"[MQTT] Connected as: {MQTT_CLIENT_ID}")
        client.subscribe(MQTT_TOPIC, qos=1)
        print(f"[MQTT] Subscribed to: {MQTT_TOPIC} with QoS 1")
    else:
        print(f"[MQTT] Connection failed: {reason_code}")


def on_disconnect(client, userdata, flags, reason_code, properties):
    print(f"[MQTT] Disconnected (reason: {reason_code}), will reconnect...")


def on_subscribe(client, userdata, mid, reason_codes, properties):
    print(f"[MQTT] Subscription confirmed: {reason_codes}")


def on_message(client, userdata, msg):
    """Handle incoming MQTT message."""
    stats["received"] += 1

    try:
        data = json.loads(msg.payload.decode())
        reading_id = data.get('reading_id', 'unknown')
        print(f"[MQTT] Received reading {reading_id}")

        # Try to send immediately
        if not send_to_firebase(data):
            # Queue for later if immediate send fails
            with queue_lock:
                message_queue.append(data)
            print(f"[QUEUE] Reading {reading_id} queued (queue size: {len(message_queue)})")

    except json.JSONDecodeError as e:
        print(f"[ERROR] Invalid JSON: {e}")
    except Exception as e:
        print(f"[ERROR] {type(e).__name__}: {e}")


def print_stats():
    """Print statistics periodically."""
    while True:
        time.sleep(300)  # Every 5 minutes
        print(f"[STATS] Received: {stats['received']}, Sent OK: {stats['sent_ok']}, "
              f"Failed: {stats['send_failed']}, Retries: {stats['retries']}, "
              f"Queued: {len(message_queue)}")


def main():
    print("=" * 50)
    print("MQTT to Firebase Bridge Starting...")
    print(f"Client ID: {MQTT_CLIENT_ID}")
    print(f"Topic: {MQTT_TOPIC}")
    print(f"Firebase: {FIREBASE_URL}")
    print(f"Max retries: {MAX_RETRIES}")
    print("=" * 50)

    # Start background threads
    queue_thread = threading.Thread(target=process_queue, daemon=True)
    queue_thread.start()
    print("[QUEUE] Background queue processor started")

    stats_thread = threading.Thread(target=print_stats, daemon=True)
    stats_thread.start()
    print("[STATS] Statistics reporter started")

    # MQTT client setup
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=MQTT_CLIENT_ID)
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.on_subscribe = on_subscribe

    # Enable automatic reconnection
    client.reconnect_delay_set(min_delay=1, max_delay=120)

    while True:
        try:
            print("[MQTT] Connecting to broker...")
            client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
            client.loop_forever()
        except KeyboardInterrupt:
            print("\n[EXIT] Shutting down...")
            client.disconnect()
            break
        except Exception as e:
            print(f"[ERROR] Connection error: {e}")
            print("[MQTT] Reconnecting in 10 seconds...")
            time.sleep(10)


if __name__ == "__main__":
    main()
