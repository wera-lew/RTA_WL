from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='enrichment-group', # INNY group_id niż poprzednio
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

for msg in consumer:
    tx = msg.value
    
    # Logika przypisywania poziomu ryzyka
    if tx['amount'] > 3000:
        tx['risk_level'] = "HIGH"
    elif tx['amount'] > 1000:
        tx['risk_level'] = "MEDIUM"
    else:
        tx['risk_level'] = "LOW"
    
    # Wyświetlamy wzbogaconą transakcję
    print(f"[{tx['risk_level']}] {tx['tx_id']} | "
          f"{tx['amount']:.2f} PLN | "
          f"Store: {tx['store']} | "
          f"Cat: {tx['category']}")
