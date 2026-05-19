import wfdb
import paho.mqtt.client as mqtt
import json
import time
import numpy as np

# Connect to MQTT broker
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect("localhost", 1883, 60)

print("Connected to MQTT broker. Starting to publish vitals...")

# Read the data file
record = wfdb.rdrecord('data/3000003/3000003n')
signals = record.p_signal
sig_names = record.sig_name

print(f"Loaded {len(signals)} samples with signals: {sig_names}")

def get_value(row, sig_names, name, default):
    """Safely get a signal value, return default if missing or NaN"""
    if name in sig_names:
        idx = sig_names.index(name)
        val = row[idx]
        if np.isnan(val) or val == 0.0:
            return default
        return round(float(val), 1)
    return default

# Loop through every row and publish
for i, row in enumerate(signals):
    
    # Extract each vital (use defaults if sensor was off)
    heart_rate  = get_value(row, sig_names, 'HR',     75.0)
    spo2        = get_value(row, sig_names, 'SpO2',   97.0)
    bp_systolic = get_value(row, sig_names, 'NBPSys', 120.0)
    bp_diastolic= get_value(row, sig_names, 'NBPDias',80.0)
    resp_rate   = get_value(row, sig_names, 'RESP',   16.0)

    payload = {
        "patient_id": "patient_3000003",
        "sample_index": i,
        "timestamp": time.time(),
        "heart_rate": heart_rate,
        "spo2": spo2,
        "bp_systolic": bp_systolic,
        "bp_diastolic": bp_diastolic,
        "resp_rate": resp_rate
    }

    # Publish to MQTT topic
    topic = "icu/patient_3000003/vitals"
    client.publish(topic, json.dumps(payload))
    
    print(f"[{i+1}/{len(signals)}] HR={heart_rate} SpO2={spo2}% BP={bp_systolic}/{bp_diastolic}")
    
    time.sleep(1)  # 1 second between readings (simulating real-time)

print("Done publishing all samples!")
client.disconnect()