import re
from collections import Counter

import torch
import torch.nn as nn

TOKEN_RE = re.compile(r"[a-z0-9#']+")


def tokenize(text):
    return TOKEN_RE.findall(text.lower())


def bigrams(tokens):
    return tokens + [f"{a}_{b}" for a, b in zip(tokens, tokens[1:])]


class Vocab:
    def __init__(self, itos):
        self.itos = itos
        self.stoi = {t: i for i, t in enumerate(itos)}

    @classmethod
    def build(cls, texts, min_freq=2):
        counts = Counter(t for x in texts for t in bigrams(tokenize(x)))
        return cls(["<unk>"] + sorted(t for t, c in counts.items() if c >= min_freq))

    def encode(self, text):
        ids = [self.stoi.get(t, 0) for t in bigrams(tokenize(text))]
        return ids or [0]


class EmbeddingBagClassifier(nn.Module):
    """fastText-style classifier: mean of unigram+bigram embeddings -> MLP."""

    def __init__(self, vocab_size, num_classes, dim=64):
        super().__init__()
        self.embedding = nn.EmbeddingBag(vocab_size, dim, mode="mean")
        self.head = nn.Sequential(nn.Dropout(0.2), nn.Linear(dim, 64), nn.ReLU(), nn.Linear(64, num_classes))

    def forward(self, ids, offsets):
        return self.head(self.embedding(ids, offsets))


def to_batch(vocab, texts):
    encoded = [vocab.encode(t) for t in texts]
    offsets = torch.tensor([0] + [len(e) for e in encoded[:-1]]).cumsum(0)
    ids = torch.tensor([i for e in encoded for i in e])
    return ids, offsets
