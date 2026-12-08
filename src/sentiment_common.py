"""Shared code for ALL versions (serial, MPI, Ray, Spark).

Every version must use exactly the same classifier and the same labelling
rule, so the counts can be compared one-to-one in tests/test_correctness.py.
"""
import csv
import json

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

POS_THRESHOLD = 0.05   # standard VADER thresholds (Hutto & Gilbert, 2014)
NEG_THRESHOLD = -0.05


def load_reviews(path, limit=None):
    """Read the 'Text' column of a reviews CSV into a list of strings."""
    texts = []
    with open(path, newline="", encoding="utf-8") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if limit and i >= limit:
                break
            texts.append(row["Text"])
    return texts


def label(compound):
    if compound >= POS_THRESHOLD:
        return "pos"
    if compound <= NEG_THRESHOLD:
        return "neg"
    return "neu"


def count_labels(texts, analyzer=None):
    """Classify every review and return {'pos': .., 'neg': .., 'neu': ..}."""
    analyzer = analyzer or SentimentIntensityAnalyzer()
    counts = {"pos": 0, "neg": 0, "neu": 0}
    for text in texts:
        counts[label(analyzer.polarity_scores(text)["compound"])] += 1
    return counts


def merge_counts(a, b):
    return {k: a[k] + b[k] for k in ("pos", "neg", "neu")}


def report(impl, workers, n, counts, seconds):
    """Print ONE json line; tests and benchmarks parse it."""
    print(json.dumps({
        "impl": impl, "workers": workers, "n": n,
        "pos": counts["pos"], "neg": counts["neg"], "neu": counts["neu"],
        "seconds": round(seconds, 4),
    }))
