"""Trains both models and writes artifacts/ (run at image build time)."""
import csv
import json
import sys
from pathlib import Path

import joblib
import torch
import torch.nn.functional as F
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline

from models import EmbeddingBagClassifier, Vocab, to_batch

DATA = Path(sys.argv[1] if len(sys.argv) > 1 else "../data/train.csv")
ART = Path("artifacts")
ART.mkdir(exist_ok=True)
torch.manual_seed(0)

with open(DATA, encoding="utf-8") as f:
    rows = list(csv.DictReader(f))
texts = [r["text"] for r in rows]
labels_raw = [r["label"] for r in rows]
labels = sorted(set(labels_raw))
y = [labels.index(l) for l in labels_raw]
X_tr, X_te, y_tr, y_te = train_test_split(texts, y, test_size=0.2, random_state=0, stratify=y)

# Model A: TF-IDF + logistic regression baseline
sk = make_pipeline(TfidfVectorizer(ngram_range=(1, 2), min_df=2, sublinear_tf=True),
                   LogisticRegression(max_iter=2000, C=4.0))
sk.fit(X_tr, y_tr)
print("== tfidf_logreg ==")
print(classification_report(y_te, sk.predict(X_te), target_names=labels, digits=3))
joblib.dump(sk, ART / "tfidf_logreg.joblib")

# Model B: PyTorch EmbeddingBag network
vocab = Vocab.build(X_tr)
model = EmbeddingBagClassifier(len(vocab.itos), len(labels))
opt = torch.optim.Adam(model.parameters(), lr=5e-3)
for epoch in range(8):
    model.train()
    perm = torch.randperm(len(X_tr)).tolist()
    for i in range(0, len(perm), 64):
        idx = perm[i:i + 64]
        ids, offsets = to_batch(vocab, [X_tr[j] for j in idx])
        loss = F.cross_entropy(model(ids, offsets), torch.tensor([y_tr[j] for j in idx]))
        opt.zero_grad()
        loss.backward()
        opt.step()
model.eval()
with torch.no_grad():
    pred = model(*to_batch(vocab, X_te)).argmax(1).tolist()
print("== embedding_bag_nn ==")
print(classification_report(y_te, pred, target_names=labels, digits=3))
torch.save(model.state_dict(), ART / "embedding_bag.pt")
(ART / "meta.json").write_text(json.dumps({"labels": labels, "vocab": vocab.itos}))
