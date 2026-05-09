from flask import Flask, render_template_string, jsonify
import json
import threading
from kafka import KafkaConsumer

app = Flask(__name__)

results = []
lock = threading.Lock()

def consume():
    consumer = KafkaConsumer(
        'predictions',
        bootstrap_servers='localhost:9092',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='latest'
    )
    for message in consumer:
        try:
            data = message.value
            result_str = data.get("result", "")
            parts = result_str.split("|")
            if len(parts) != 3:
                continue
            prediction = parts[0]
            probability = float(parts[1])
            amount = float(parts[2])
            is_fraud = prediction == "FRAUD"
            result = {
                "amount": amount,
                "prediction": prediction,
                "probability": probability,
                "is_fraud": bool(is_fraud)
            }
            with lock:
                results.insert(0, result)
                if len(results) > 1000:
                    results.pop()
        except Exception as e:
            print(f"Error: {e}")

HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Fraud Detection Dashboard</title>
    <style>
        body { font-family: Arial; background: #0f172a; color: white; margin: 0; padding: 20px; }
        h1 { color: #38bdf8; text-align: center; }
        .stats { display: flex; justify-content: center; gap: 30px; margin: 20px 0; }
        .stat-box { background: #1e293b; padding: 20px 40px; border-radius: 10px; text-align: center; }
        .stat-box h2 { margin: 0; font-size: 36px; }
        .stat-box p { margin: 5px 0 0; color: #94a3b8; }
        .fraud-box h2 { color: #f87171; }
        .legit-box h2 { color: #4ade80; }
        .total-box h2 { color: #38bdf8; }
        table { width: 100%; border-collapse: collapse; margin-top: 20px; }
        th { background: #1e293b; padding: 12px; text-align: left; color: #38bdf8; }
        td { padding: 10px 12px; border-bottom: 1px solid #1e293b; }
        tr:hover { background: #1e293b; }
        .fraud-row { background: #450a0a; }
        .fraud-row:hover { background: #7f1d1d; }
        .badge-fraud { background: #ef4444; padding: 3px 10px; border-radius: 20px; font-size: 12px; font-weight: bold; }
        .badge-legit { background: #22c55e; padding: 3px 10px; border-radius: 20px; font-size: 12px; font-weight: bold; }
        .live { display: inline-block; width: 10px; height: 10px; background: #22c55e; border-radius: 50%; margin-right: 8px; animation: pulse 1s infinite; }
        .pipeline { text-align: center; color: #94a3b8; margin-bottom: 20px; font-size: 14px; }
        @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:0.3} }
    </style>
    <script>
        async function update() {
            const res = await fetch('/data');
            const data = await res.json();
            document.getElementById('total').textContent = data.total;
            document.getElementById('fraud').textContent = data.fraud;
            document.getElementById('legit').textContent = data.legit;
            let html = '';
            data.results.forEach(r => {
                const cls = r.is_fraud ? 'fraud-row' : '';
                const badge = r.is_fraud ? '<span class="badge-fraud">FRAUD</span>' : '<span class="badge-legit">LEGITIMATE</span>';
                html += `<tr class="${cls}"><td>$${r.amount}</td><td>${badge}</td><td>${r.probability}%</td></tr>`;
            });
            document.getElementById('tbody').innerHTML = html;
        }
        setInterval(update, 2000);
        update();
    </script>
</head>
<body>
    <h1><span class="live"></span>Real-Time Fraud Detection Dashboard</h1>
    <div class="pipeline">Pipeline: Kafka Producer → Apache Kafka → Apache Spark → Predictions → Dashboard</div>
    <div class="stats">
        <div class="stat-box total-box"><h2 id="total">0</h2><p>Total Transactions</p></div>
        <div class="stat-box fraud-box"><h2 id="fraud">0</h2><p>Fraud Detected</p></div>
        <div class="stat-box legit-box"><h2 id="legit">0</h2><p>Legitimate</p></div>
    </div>
    <table>
        <thead><tr><th>Amount</th><th>Prediction</th><th>Fraud Probability</th></tr></thead>
        <tbody id="tbody"></tbody>
    </table>
</body>
</html>
"""

@app.route('/')
def index():
    return render_template_string(HTML)

@app.route('/data')
def data():
    with lock:
        fraud = sum(1 for r in results if r['is_fraud'])
        return jsonify({
            "results": results,
            "total": len(results),
            "fraud": fraud,
            "legit": len(results) - fraud
        })

if __name__ == '__main__':
    t = threading.Thread(target=consume, daemon=True)
    t.start()
    app.run(host='0.0.0.0', port=5000, debug=False)