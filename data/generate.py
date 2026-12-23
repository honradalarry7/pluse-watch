"""Generates a labeled training set and a replay stream of synthetic social posts.

Real deployments ingest live feeds; for a reproducible, license-free demo we
synthesize posts from templates, including hard negatives ("concert was fire").
Swap in CrisisLex / CrisisNLP data by producing the same CSV/JSONL schema.
"""
import csv
import json
import random
from pathlib import Path

random.seed(7)
OUT = Path(__file__).parent

CITIES = [
    ("Manila", 14.60, 121.00), ("Tokyo", 35.68, 139.69), ("Los Angeles", 34.05, -118.24),
    ("London", 51.50, -0.12), ("Mumbai", 19.07, 72.87), ("Jakarta", -6.20, 106.80),
    ("Mexico City", 19.43, -99.13), ("Istanbul", 41.00, 28.97), ("New York", 40.71, -74.00),
    ("Sydney", -33.86, 151.20), ("Sao Paulo", -23.55, -46.63), ("Lagos", 6.52, 3.38),
]

TEMPLATES = {
    "earthquake": [
        "Strong earthquake just shook {c}, buildings swaying",
        "Felt a massive quake in {c} right now, everyone ran outside",
        "Magnitude {m} tremor reported near {c}",
        "Ground shaking hard in {c}, items falling off shelves",
        "Aftershock again in {c}, cracks in the walls",
    ],
    "fire": [
        "Huge fire at a warehouse in {c}, black smoke everywhere",
        "Building on fire downtown {c}, firefighters on scene",
        "Wildfire spreading fast near {c}, evacuations ordered",
        "Flames visible from the highway outside {c}",
        "Apartment block burning in {c}, people trapped",
    ],
    "flood": [
        "Streets completely flooded in {c} after heavy rain",
        "Flash flood warning for {c}, water rising quickly",
        "Cars stuck in floodwater across {c}",
        "River overflowed its banks in {c}",
        "Water up to our knees inside the house in {c}",
    ],
    "violence": [
        "Shots fired near the central station in {c}, police everywhere",
        "Reports of an explosion in {c}, area cordoned off",
        "Armed robbery in progress at a mall in {c}",
        "Police responding to a stabbing in {c}",
        "Loud blast heard across {c}, smoke rising",
    ],
    "outage": [
        "Entire neighborhood in {c} lost power",
        "Massive blackout across {c} right now",
        "Mobile network down all over {c}",
        "Water supply cut off in parts of {c}",
        "Airport systems down in {c}, all flights delayed",
    ],
    "accident": [
        "Major pileup on the expressway in {c}, multiple injured",
        "Train derailed outside {c}",
        "Bus crash in {c}, ambulances arriving",
        "Bridge partially collapsed in {c}",
        "Crane fell onto the street in {c}",
    ],
    "none": [
        "Great coffee this morning in {c}",
        "Traffic is a bit slow in {c} today as usual",
        "Watching the game tonight with friends in {c}",
        "New restaurant opened in {c}, food is amazing",
        "Beautiful sunset over {c}",
        "Concert in {c} was fire tonight",
        "This new phone update is a disaster lol",
        "My inbox is flooded with emails",
        "That movie was explosive, loved it",
        "Shopping weekend in {c}",
        "The crowd in {c} went wild after that goal",
        "Earthquake drill at school today in {c}",
        "Power nap after work, so tired",
        "Stock market crash memes are everywhere",
    ],
}
PREFIX = ["", "", "BREAKING: ", "omg ", "Just now: ", "Anyone else? ", "UPDATE: ", "wow "]
SUFFIX = ["", "", " #breaking", " stay safe", " !!!", " pls share", " #news", " what is happening"]
LABEL_WEIGHTS = {"none": 0.55, "earthquake": 0.07, "fire": 0.08, "flood": 0.08,
                 "violence": 0.07, "outage": 0.08, "accident": 0.07}


def sample_label():
    return random.choices(list(LABEL_WEIGHTS), weights=list(LABEL_WEIGHTS.values()))[0]


def make_post(label):
    city, lat, lon = random.choice(CITIES)
    body = random.choice(TEMPLATES[label]).format(c=city, m=round(random.uniform(4.5, 7.8), 1))
    text = random.choice(PREFIX) + body + random.choice(SUFFIX)
    return {"text": text, "city": city,
            "lat": round(lat + random.uniform(-0.15, 0.15), 4),
            "lon": round(lon + random.uniform(-0.15, 0.15), 4)}


def main():
    with open(OUT / "train.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["text", "label"])
        for _ in range(8000):
            label = sample_label()
            w.writerow([make_post(label)["text"], label])

    sources = ["social", "social", "social", "news_rss", "sensor_feed"]
    with open(OUT / "stream.jsonl", "w", encoding="utf-8") as f:
        for i in range(5000):
            post = make_post(sample_label())
            post.update({"id": f"evt-{i:06d}", "source": random.choice(sources)})
            f.write(json.dumps(post, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
