from kafka import KafkaConsumer
import json
import pickle
import numpy as np

import requests

NTFY_TOPIC = "icu-alert-maham-3000003"

def send_alert(message, severity="critical"):
    try:
        requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=message.encode('utf-8'),
            headers={
                "Title": "ICU PATIENT ALERT",
                "Priority": "urgent",
                "Tags": "rotating_light,hospital"
            }
        )
        print(f"   📟 Alert sent!")
    except Exception as e:
        print(f"   Alert error: {e}")

# Load the trained ML model
with open('scripts/anomaly_model.pkl', 'rb') as f:
    anomaly_model = pickle.load(f)

print("✅ ML Anomaly model loaded!")

# Define thresholds
THRESHOLDS = {
    'heart_rate':   {'min': 40,  'max': 150},
    'spo2':         {'min': 90,  'max': 100},
    'bp_systolic':  {'min': 70,  'max': 180},
    'bp_diastolic': {'min': 40,  'max': 120},
    'resp_rate':    {'min': 8,   'max': 30},
}

consumer = KafkaConsumer(
    'icu-vitals',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='alert-system-group-v2'
)

print("🏥 ICU Alert System running...")
print("   Monitoring: Threshold Rules + ML Anomaly Detection")
print("-" * 60)

for message in consumer:
    data = message.value
    patient = data['patient_id']
    alerts = []

    # --- Rule 1: Threshold Checks ---
    for vital, limits in THRESHOLDS.items():
        value = data.get(vital, None)
        if value is None:
            continue
        if value < limits['min']:
            alerts.append(f"🔴 THRESHOLD: LOW {vital.upper()} = {value} (min: {limits['min']})")
        elif value > limits['max']:
            alerts.append(f"🔴 THRESHOLD: HIGH {vital.upper()} = {value} (max: {limits['max']})")

    # --- Rule 2: ML Anomaly Detection ---
    vitals_array = np.array([[
        data['heart_rate'],
        data['spo2'],
        data['bp_systolic'],
        data['bp_diastolic'],
        data['resp_rate']
    ]])

    prediction = anomaly_model.predict(vitals_array)[0]
    score = anomaly_model.decision_function(vitals_array)[0]

    if prediction == -1:
        alerts.append(f"🟡 ML ANOMALY: Unusual vital pattern detected (score: {score:.3f})")

    # --- Output ---
    if alerts:
     print(f"\n🚨 ALERTS for {patient}:")
    for alert in alerts:
        print(f"   {alert}")
        send_alert(alert)
        print(f"   Vitals → HR={data['heart_rate']} SpO2={data['spo2']}% "
              f"BP={data['bp_systolic']}/{data['bp_diastolic']} RESP={data['resp_rate']}")
    else:
        print(f"✅ {patient} — HR={data['heart_rate']} "
              f"SpO2={data['spo2']}% BP={data['bp_systolic']}/{data['bp_diastolic']} "
              f"RESP={data['resp_rate']} | ML Score={score:.3f}")