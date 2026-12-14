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


_analyzer = None


def get_analyzer():
    """One VADER analyzer per process (loading the lexicon is slow, so do it once).
    Spark and Ray reuse their Python worker processes, so they also load it once."""
    global _analyzer
    if _analyzer is None:
        _analyzer = SentimentIntensityAnalyzer()
    return _analyzer


def label(compound):
    if compound >= POS_THRESHOLD:
        return "pos"
    if compound <= NEG_THRESHOLD:
        return "neg"
    return "neu"


def count_labels(texts, analyzer=None, on_progress=None, every=500):
    """Classify every review and return {'pos': .., 'neg': .., 'neu': ..}.

    on_progress(done, counts) is called every `every` reviews (used only by the
    web dashboard to show live progress; it is None in benchmarks).
    """
    analyzer = analyzer or get_analyzer()
    counts = {"pos": 0, "neg": 0, "neu": 0}
    for i, text in enumerate(texts, 1):
        counts[label(analyzer.polarity_scores(text)["compound"])] += 1
        if on_progress and i % every == 0:
            on_progress(i, counts)
    return counts


def score_chunk_live(impl, chunk_id, texts, analyzer=None):
    """count_labels + live events (chunk IN -> progress -> result OUT).

    Same result as count_labels; the events are sent only if EVENTS_URL is set.
    """
    import time
    import events
    if not events.enabled():
        return count_labels(texts, analyzer)
    t0 = time.perf_counter()
    events.emit("chunk_in", impl=impl, chunk=chunk_id, size=len(texts))
    counts = count_labels(
        texts, analyzer, every=max(200, len(texts) // 5),
        on_progress=lambda done, c: events.emit(
            "progress", impl=impl, chunk=chunk_id, done=done, size=len(texts)))
    events.emit("chunk_out", impl=impl, chunk=chunk_id, size=len(texts),
                counts=counts, seconds=round(time.perf_counter() - t0, 4))
    return counts


def merge_counts(a, b):
    return {k: a[k] + b[k] for k in ("pos", "neg", "neu")}


def report(impl, workers, n, counts, seconds, nodes=None):
    """Print ONE json line; tests, benchmarks and the dashboard parse it.

    nodes = the containers (hostnames) that did the work.
    """
    print(json.dumps({
        "impl": impl, "workers": workers, "n": n,
        "pos": counts["pos"], "neg": counts["neg"], "neu": counts["neu"],
        "seconds": round(seconds, 4),
        "nodes": sorted(set(nodes)) if nodes else [],
    }), flush=True)
