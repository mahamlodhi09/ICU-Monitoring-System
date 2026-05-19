import paho.mqtt.client as mqtt
from kafka import KafkaProducer
import json

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Kafka producer connected. Waiting for MQTT messages...")

def on_connect(client, userdata, flags, reason_code, properties):
    print("Connected to MQTT broker!")
    client.subscribe("icu/+/vitals")  # subscribe to all patients
    print("Subscribed to: icu/+/vitals")

def on_message(client, userdata, msg):
    data = json.loads(msg.payload.decode())
    producer.send('icu-vitals', value=data)
    print(f"Kafka ← MQTT: {data['patient_id']} HR={data['heart_rate']} SpO2={data['spo2']}%")

# Connect to MQTT
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message
mqtt_client.connect("localhost", 1883, 60)

print("Bridge running... Press Ctrl+C to stop")
mqtt_client.loop_forever()