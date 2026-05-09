import pandas as pd
import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

df = pd.read_csv('data/creditcard.csv')
df = df.drop(columns=['Time'])

fraud_df = df[df['Class'] == 1]
legit_df = df[df['Class'] == 0]

print(f"Loaded {len(fraud_df)} fraud and {len(legit_df)} legitimate transactions")
print("Sending 1 fraud every 10 transactions...\n")

fraud_idx = 0
legit_idx = 0
count = 0

while legit_idx < len(legit_df):
    for _ in range(10):
        if legit_idx >= len(legit_df):
            break
        transaction = legit_df.iloc[legit_idx].to_dict()
        producer.send('transactions', value=transaction)
        legit_idx += 1
        count += 1

    if fraud_idx < len(fraud_df):
        transaction = fraud_df.iloc[fraud_idx].to_dict()
        producer.send('transactions', value=transaction)
        fraud_idx += 1
        count += 1
        print(f"[FRAUD INJECTED] transaction {count}: Amount=${transaction['Amount']:.2f}")

    time.sleep(0.5)

producer.flush()
print("Done.")