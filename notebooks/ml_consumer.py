from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import json
import requests

# 1. Inicjalizacja Konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='ml-scoring',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# 2. Inicjalizacja Producenta Alertów
alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

API_URL = "http://localhost:8001/score"

print("Konsument ML uruchomiony... Czekam na transakcje do analizy...")

for msg in consumer:
    tx = msg.value
    
    # Przygotowanie cech dla modelu (identycznie jak w treningu)
    # Wyciągamy godzinę z ISO timestampu
    dt = datetime.fromisoformat(tx['timestamp'])
    
    payload = {
        "amount": tx['amount'],
        "hour": dt.hour,
        "is_electronics": 1 if tx['category'] == 'elektronika' else 0,
        "tx_per_day": 5  # Zakładamy stałą wartość dla uproszczenia ćwiczenia
    }
    
    try:
        # 3. Odpytujemy nasze API FastAPI
        response = requests.post(API_URL, json=payload)
        result = response.json()
        
        if result['is_fraud']:
            # Dodajemy wyniki ML do transakcji przed wysłaniem alertu
            tx['ml_fraud_probability'] = result['fraud_probability']
            alert_producer.send('alerts', value=tx)
            
            print(f"!!! ML ALERT !!! ID: {tx['tx_id']} | "
                  f"Prob: {result['fraud_probability']:.2f} | "
                  f"Amt: {tx['amount']} PLN")
        else:
            print(f"Analiza ML: OK ({tx['tx_id']})")
            
    except Exception as e:
        print(f"Błąd połączenia z API: {e}")

alert_producer.flush()
