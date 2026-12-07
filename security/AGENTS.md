# security — agent notes

Composable security middleware above `agent`: taint policy, secret substitution/redaction and egress checks. It must stay deterministic, copy-before-write, and must never persist plaintext secrets.
