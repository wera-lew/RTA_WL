from kafka import KafkaProducer
import json, random, time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sklepy = ['Warszawa', 'Kraków', 'Gdańsk', 'Wrocław']
kategorie = ['elektronika', 'odzież', 'żywność', 'książki']

def generate_transaction():
    # Losujemy, czy ta transakcja ma być "podejrzana" (5% szans)
    is_suspicious = random.random() < 0.05
    
    if is_suspicious:
        tx_id = f'FRAUD-{random.randint(1000,9999)}'
        amount = round(random.uniform(3001.0, 5000.0), 2) # kwota > 3000
        category = 'elektronika'                          # kategoria elektronika
        hour = random.randint(0, 5)                       # godzina nocna 0-5
    else:
        tx_id = f'TX{random.randint(1000,9999)}'
        amount = round(random.uniform(5.0, 3000.0), 2)
        category = random.choice(kategorie)
        hour = random.randint(6, 23)                      # reszta dnia

    return {
        'tx_id': tx_id,
        'user_id': f'u{random.randint(1,20):02d}',
        'amount': amount,
        'store': random.choice(sklepy),
        'category': category,
        'hour': hour, # dodane nowe pole
        'timestamp': datetime.now().isoformat(),
    }

for i in range(100):
    tx = generate_transaction()
    producer.send('transactions', value=tx)
    # Dodajemy wyświetlanie godziny w logach, żebyś widziała różnicę
    print(f"[{i+1}] {tx['tx_id']} | {tx['amount']:.2f} PLN | {tx['category']} | Hour: {tx['hour']}")
    time.sleep(0.5)

producer.flush()
producer.close()
