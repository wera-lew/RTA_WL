from fastapi import FastAPI
from pydantic import BaseModel
import pickle
import numpy as np

app = FastAPI(title="Fraud Detection API")

# Ładujemy model raz przy starcie serwera
model = pickle.load(open('fraud_model.pkl', 'rb'))

class Transaction(BaseModel):
    amount: float
    hour: int
    is_electronics: int
    tx_per_day: int

@app.post("/score")
async def score_transaction(tx: Transaction):
    # Przygotowanie danych do formatu, który rozumie sklearn
    features = np.array([[tx.amount, tx.hour, tx.is_electronics, tx.tx_per_day]])
    
    # Predykcja (0 lub 1)
    prediction = model.predict(features)[0]
    # Prawdopodobieństwo (np. 0.95, że to fraud)
    probability = model.predict_proba(features)[0][1]
    
    return {
        "is_fraud": bool(prediction),
        "fraud_probability": float(probability)
    }

# Dodatek z pracy domowej: endpoint /health
@app.get("/health")
async def health_check():
    return {"status": "ok", "model_loaded": model is not None}
