import math

from sklearn.ensemble import IsolationForest


def features(event):
    values = [event.get("old_length"), event.get("new_length"), event.get("bytes_changed")]
    if any(value is None for value in values):
        return None
    old, new, delta = values
    return [math.log1p(max(0, old)), math.log1p(max(0, new)), math.log1p(abs(delta)), delta / max(1, old), int(event["is_bot"])]


class AnomalyDetector:
    def __init__(self):
        self.model = None

    def train(self, events):
        samples = [sample for event in events if (sample := features(event)) is not None]
        if len(samples) >= 100:
            self.model = IsolationForest(n_estimators=64, contamination=0.03, random_state=42, n_jobs=1).fit(samples)

    def score(self, event):
        sample = features(event)
        if sample is None:
            return dict(suspicious=False, score=None, method="unavailable", reason="Edit sizes missing")
        deletion = event["bytes_changed"] <= -1000 and event["new_length"] < event["old_length"] * 0.2
        if self.model is None:
            return dict(suspicious=deletion, score=None, method="rules", reason="Large deletion" if deletion else "Model warming up")
        score = float(self.model.decision_function([sample])[0])
        flagged = score < 0 or deletion
        return dict(suspicious=flagged, score=score, method="isolation_forest", reason="Large deletion" if deletion else ("Unusual edit-size pattern" if flagged else "Typical edit"))
