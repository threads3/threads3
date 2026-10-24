"""Word frequency helpers."""
import re


def top_words(text, n):
    """Return the n most common words as (word, count) pairs."""
    counts = {}
    for w in re.findall(r"[a-z0-9']+", text.lower()):
        counts[w] = counts.get(w, 0) + 1
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:n]
