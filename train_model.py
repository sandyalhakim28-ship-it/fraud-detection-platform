import pandas as pd
import numpy as np
from lightgbm import LGBMClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, accuracy_score
from sklearn.preprocessing import StandardScaler
import joblib
import os

df = pd.read_csv("data/creditcard.csv")

print(f"Total transactions: {len(df)}")
print(f"Fraud cases: {df['Class'].sum()}")
print(f"Legitimate cases: {(df['Class'] == 0).sum()}")

scaler = StandardScaler()
df['Amount'] = scaler.fit_transform(df[['Amount']])
df = df.drop(columns=['Time'])

X = df.drop(columns=['Class'])
y = df['Class']

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y
)

neg = (y_train == 0).sum()
pos = (y_train == 1).sum()
scale = neg / pos
print(f"Class imbalance ratio: {scale:.1f} (used as scale_pos_weight)")

model = LGBMClassifier(
    n_estimators=500,
    learning_rate=0.05,
    num_leaves=31,
    scale_pos_weight=scale,
    is_unbalance=False,
    random_state=42,
    n_jobs=-1,
    verbose=-1
)

print("Training LightGBM model...")
model.fit(X_train, y_train)

y_pred = model.predict(X_test)

print("\n--- MODEL RESULTS ---")
print(f"Accuracy: {accuracy_score(y_test, y_pred) * 100:.2f}%")
print(classification_report(y_test, y_pred, target_names=["Legitimate", "Fraud"]))

os.makedirs("models", exist_ok=True)
joblib.dump(model, "models/fraud_model.pkl")
joblib.dump(scaler, "models/scaler.pkl")
joblib.dump(X.columns.tolist(), "models/feature_names.pkl")

print("LightGBM model saved to models/fraud_model.pkl")