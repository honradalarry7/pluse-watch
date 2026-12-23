"""Parallel multi-model inference service.

Each batch is scored by a TF-IDF/LogReg model and a PyTorch network concurrently;
probabilities are combined with a weighted ensemble.
"""
import asyncio
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List

import joblib
import numpy as np
import torch
from fastapi import FastAPI
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import BaseModel

from models import EmbeddingBagClassifier, Vocab, to_batch

ART = os.getenv("ARTIFACTS", "artifacts")
WEIGHTS = {"tfidf_logreg": float(os.getenv("W_SK", "0.4")), "embedding_bag_nn": float(os.getenv("W_NN", "0.6"))}

meta = json.load(open(f"{ART}/meta.json"))
LABELS = meta["labels"]
NONE_IDX = LABELS.index("none")
vocab = Vocab(meta["vocab"])
sk_model = joblib.load(f"{ART}/tfidf_logreg.joblib")
nn_model = EmbeddingBagClassifier(len(vocab.itos), len(LABELS))
nn_model.load_state_dict(torch.load(f"{ART}/embedding_bag.pt"))
nn_model.eval()
torch.set_num_threads(1)

pool = ThreadPoolExecutor(max_workers=4)
INFER_LATENCY = Histogram("model_inference_seconds", "Per-model batch latency", ["model"])
ITEMS = Counter("model_items_scored_total", "Items scored", ["label"])

app = FastAPI(title="PulseWatch Model Service", version="1.0.0")
app.mount("/metrics", make_asgi_app())


class Item(BaseModel):
    id: str
    text: str


class PredictRequest(BaseModel):
    items: List[Item]


def run_sklearn(texts):
    with INFER_LATENCY.labels("tfidf_logreg").time():
        return sk_model.predict_proba(texts)


def run_torch(texts):
    with INFER_LATENCY.labels("embedding_bag_nn").time(), torch.no_grad():
        return torch.softmax(nn_model(*to_batch(vocab, texts)), dim=1).numpy()


@app.get("/health")
def health():
    return {"status": "ok", "labels": LABELS, "weights": WEIGHTS}


@app.post("/predict")
async def predict(req: PredictRequest) -> Dict:
    texts = [i.text for i in req.items]
    if not texts:
        return {"results": [], "latency_ms": 0.0}
    start = time.perf_counter()
    loop = asyncio.get_running_loop()
    p_sk, p_nn = await asyncio.gather(
        loop.run_in_executor(pool, run_sklearn, texts),
        loop.run_in_executor(pool, run_torch, texts),
    )
    probs = WEIGHTS["tfidf_logreg"] * p_sk + WEIGHTS["embedding_bag_nn"] * p_nn
    probs /= probs.sum(axis=1, keepdims=True)
    results = []
    for item, p, a, b in zip(req.items, probs, p_sk, p_nn):
        k = int(np.argmax(p))
        ITEMS.labels(LABELS[k]).inc()
        results.append({
            "id": item.id,
            "label": LABELS[k],
            "confidence": round(float(p[k]), 4),
            "event_score": round(1.0 - float(p[NONE_IDX]), 4),
            "models": {"tfidf_logreg": LABELS[int(np.argmax(a))], "embedding_bag_nn": LABELS[int(np.argmax(b))]},
            "agreement": bool(np.argmax(a) == np.argmax(b)),
        })
    return {"results": results, "latency_ms": round((time.perf_counter() - start) * 1000, 2)}
