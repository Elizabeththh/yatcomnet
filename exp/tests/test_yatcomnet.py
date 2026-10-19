import unittest
from pathlib import Path

from _run.yatcomnet.flows import DEPLOYMENTS, distribute, endpoint, netem, scenario, validate_hosts
from _run.yatcomnet.measure import read_download, summarize
from _run.yatcomnet.suite import SUITES


class PlanTests(unittest.TestCase):
    def test_uses_existing_pools_and_separate_names(self):
        self.assertEqual({f.name for f in (distribute, endpoint, netem, scenario)},
                         {"yatcomnet.distribute", "yatcomnet.endpoint", "yatcomnet.netem", "yatcomnet.scenario"})
        self.assertEqual({d.name: d.work_pool_name for d in DEPLOYMENTS["endpoint"]},
                         {"a100": "a100", "mi100": "mi100"})
        self.assertEqual(DEPLOYMENTS["scenario"][0].work_pool_name, "default")

    def test_local_and_bootcamp_are_distinct_experiment_hosts(self):
        host = {"binary": "/tmp/yatcomnet", "identity_dir": "/tmp/identities"}
        hosts = {
            "local": {**host, "address": "192.0.2.10"},
            "bootcamp": {
                **host, "address": "192.0.2.11", "ssh": True,
                "prefect_api_url": "http://192.0.2.10:10000/api",
            },
        }
        validate_hosts(hosts, "local")
        hosts["bootcamp"]["ssh"] = False
        with self.assertRaisesRegex(ValueError, "bootcamp"):
            validate_hosts(hosts, "local")

    def test_requires_matching_hash_and_reports_cooperation(self):
        source = {"sha256": "a" * 64, "size_bytes": 100, "source_payload_bytes": 145}
        receivers = [
            {"name": "a100", "sha256": "a" * 64, "size_bytes": 100,
             "verified_seconds": 1.2, "sources": {"bootcamp": 70, "mi100": 30}},
            {"name": "mi100", "sha256": "a" * 64, "size_bytes": 100,
             "verified_seconds": 1.6, "sources": {"bootcamp": 75, "a100": 25}},
        ]
        result = summarize("bootcamp", source, receivers)
        self.assertEqual(result["source_payload_fraction"], .725)
        self.assertEqual(result["peer_payload_bytes"], 55)
        self.assertEqual(result["slowest_receiver_seconds"], 1.6)
        receivers[0]["sha256"] = "b" * 64
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            summarize("bootcamp", source, receivers)

    def test_comprehensive_suites_registered(self):
        expected = {
            "e1_scale", "e1_scale50", "e1_ablation", "e2_hetero",
            "e3_rtt", "e3_loss", "e4_tuning", "e5_size",
            "e6_dedup", "e7_fault", "e8_kubo",
        }
        self.assertTrue(expected <= set(SUITES))

    def test_download_receives_the_expected_file(self):
        import hashlib
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "file"
            output.write_bytes(b"dataset")
            expected = hashlib.sha256(b"dataset").hexdigest()
            self.assertEqual(read_download(output, expected, 7), expected)
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                read_download(output, "0" * 64, 7)
