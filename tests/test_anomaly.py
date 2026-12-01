import unittest

from anomaly import AnomalyDetector


class AnomalyTests(unittest.TestCase):
    def test_large_deletion_is_flagged_during_warmup(self):
        result = AnomalyDetector().score(dict(old_length=10000, new_length=10, bytes_changed=-9990, is_bot=False))
        self.assertTrue(result["suspicious"])
        self.assertEqual(result["method"], "rules")

    def test_legacy_events_have_explicit_missing_features(self):
        result = AnomalyDetector().score(dict(is_bot=False))
        self.assertFalse(result["suspicious"])
        self.assertEqual(result["method"], "unavailable")

    def test_model_trains_on_realistic_feature_history(self):
        detector = AnomalyDetector()
        history = [
            dict(old_length=1000 + i * 5, new_length=1000 + i * 5 + (i % 10), bytes_changed=i % 10, is_bot=False)
            for i in range(200)
        ]
        detector.train(history)
        result = detector.score(dict(old_length=900000, new_length=10, bytes_changed=-899990, is_bot=False))
        self.assertEqual(result["method"], "isolation_forest")
        self.assertTrue(result["suspicious"])


if __name__ == "__main__":
    unittest.main()
