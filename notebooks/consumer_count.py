from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='count-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0

# TWÓJ KOD
# Dla każdej wiadomości:
#   1. store_counts[store] += 1
#   2. total_amount[store] += amount
#   3. Co 10 wiadomości: print tabela

for msg in consumer:
    tx = msg.value
    store = tx['store']
    amount = tx['amount']
    
    store_counts[store] += 1
    total_amount[store] += amount
    msg_count += 1
    
    if msg_count % 10 == 0:
        print(f"\n--- RAPORT PO {msg_count} TRANSAKCJACH ---")
        print(f"{'SKLEP':<12} | {'LICZBA':<8} | {'SUMA PLN':<10}")
        print("-" * 35)
        for s in sorted(store_counts.keys()):
            print(f"{s:<12} | {store_counts[s]:<8} | {total_amount[s]:>10.2f}")
        print("-" * 35)
