from kafka import KafkaConsumer
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import json
from datetime import datetime, timezone

import os
from dotenv import load_dotenv

load_dotenv()
# Connect to InfluxDB
client = InfluxDBClient(
    url=os.getenv("INFLUX_URL"),
    token=os.getenv("INFLUX_TOKEN"),
    org=os.getenv("INFLUX_ORG")
)
write_api = client.write_api(write_options=SYNCHRONOUS)

# Connect to Kafka
consumer = KafkaConsumer(
    'icu-vitals',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='influx-writer-group'
)

print("InfluxDB writer running... Listening to Kafka...")

for message in consumer:
    data = message.value

    point = Point("patient_vitals") \
        .tag("patient_id", data['patient_id']) \
        .field("heart_rate",   float(data['heart_rate'])) \
        .field("spo2",         float(data['spo2'])) \
        .field("bp_systolic",  float(data['bp_systolic'])) \
        .field("bp_diastolic", float(data['bp_diastolic'])) \
        .field("resp_rate",    float(data['resp_rate'])) \
        .time(datetime.now(timezone.utc))

    write_api.write(bucket="patient-vitals", record=point)
    print(f"Saved to InfluxDB → {data['patient_id']} HR={data['heart_rate']} SpO2={data['spo2']}%")