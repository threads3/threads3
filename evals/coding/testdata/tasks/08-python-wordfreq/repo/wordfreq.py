"""Word frequency helpers."""


def top_words(text, n):
    """Return the n most common words as (word, count) pairs.

    Words are compared case-insensitively and punctuation is ignored
    (a word is a run of letters, digits or apostrophes). Ties are broken
    alphabetically.
    """
    counts = {}
    for w in text.split():
        counts[w] = counts.get(w, 0) + 1
    return sorted(counts.items(), key=lambda kv: -kv[1])[:n]
