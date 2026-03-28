from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime

def score_transaction(tx):
    score = 0
    rules = []
    
    # Wyciągamy godzinę z timestampu
    dt = datetime.fromisoformat(tx['timestamp'])
    hour = dt.hour

    if tx['amount'] > 3000:
        score += 3
        rules.append("R1: Duża kwota")
    if tx['category'] == 'elektronika' and tx['amount'] > 1500:
        score += 2
        rules.append("R2: Droga elektronika")
    if hour < 6:
        score += 2
        rules.append("R3: Godzina nocna")

    return score, rules

# 2. Konfiguracja Kafki
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 3. Pętla główna
for msg in consumer:
    tx = msg.value
    score, rules = score_transaction(tx)
    
    if score >= 3:
        tx['fraud_score'] = score
        tx['triggered_rules'] = rules
        alert_producer.send('alerts', value=tx)
        print(f"!!! ALERT FRAUD !!! ID: {tx['tx_id']} | Score: {score} | Rules: {rules}")
    else:
        print(f"OK: {tx['tx_id']} (Score: {score})")
