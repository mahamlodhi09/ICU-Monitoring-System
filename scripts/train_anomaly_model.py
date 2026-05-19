import numpy as np
from sklearn.ensemble import IsolationForest
import pickle

# Normal vital signs training data
normal_data = np.array([
    [75, 98, 120, 80, 16],
    [80, 97, 118, 78, 18],
    [72, 99, 122, 82, 15],
    [78, 98, 115, 75, 17],
    [82, 96, 125, 85, 19],
    [70, 99, 110, 70, 14],
    [85, 97, 130, 88, 20],
    [74, 98, 118, 79, 16],
    [77, 99, 121, 81, 17],
    [73, 98, 117, 77, 15],
] * 50)  # repeat to make 500 samples

# Add slight random noise
noise = np.random.normal(0, 2, normal_data.shape)
training_data = normal_data + noise

# Train model
model = IsolationForest(contamination=0.05, random_state=42)
model.fit(training_data)

# Save model
with open('scripts/anomaly_model.pkl', 'wb') as f:
    pickle.dump(model, f)

print("✅ Anomaly detection model trained and saved!")
print(f"   Trained on {len(training_data)} samples")
print("   Signals: HR, SpO2, BP_sys, BP_dia, RespRate")