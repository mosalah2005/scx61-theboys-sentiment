"""Random review generator (fixed seed) - works offline, no download needed.

Same CSV schema as Kaggle 'Amazon Fine Food Reviews' (column 'Text'), so the
real dataset can be dropped in with no code change.

  python data/make_sample.py --n 5000   --out data/sample/reviews_sample.csv
  python data/make_sample.py --n 200000 --out data/reviews_big.csv   # for benchmarks
"""
import argparse
import csv
import random

POS = ["great", "delicious", "amazing", "love", "perfect", "excellent", "fresh",
       "wonderful", "best", "tasty", "happy", "recommend"]
NEG = ["terrible", "awful", "stale", "hate", "disgusting", "worst", "bad",
       "disappointed", "bland", "waste", "horrible", "refund"]
FILL = ["the", "this", "product", "arrived", "on", "time", "I", "bought", "it",
        "for", "my", "family", "coffee", "tea", "snack", "box", "and", "was",
        "very", "really", "quite", "taste", "price", "package", "again"]


def make_review(rng):
    words = [rng.choice(FILL) for _ in range(rng.randint(15, 60))]
    for _ in range(rng.randint(0, 4)):
        words.insert(rng.randrange(len(words)), rng.choice(POS if rng.random() < 0.6 else NEG))
    return " ".join(words).capitalize() + "."


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=5000)
    p.add_argument("--out", default="data/sample/reviews_sample.csv")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    rng = random.Random(a.seed)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Id", "ProductId", "Score", "Text"])
        for i in range(a.n):
            w.writerow([i + 1, f"P{rng.randint(1, 500):04d}", rng.randint(1, 5), make_review(rng)])
    print(f"wrote {a.n} reviews to {a.out}")


if __name__ == "__main__":
    main()
