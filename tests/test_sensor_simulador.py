import io
import unittest
from contextlib import redirect_stderr, redirect_stdout

from data_sources import sensor_simulador as sim


class FakeFuture:
    def __init__(self, should_fail=False, error_message="Fallo simulado de broker"):
        self.should_fail = should_fail
        self.error_message = error_message
        self.get_called = False

    def get(self, timeout=None):
        self.get_called = True
        if self.should_fail:
            raise RuntimeError(self.error_message)
        return {"status": "ok"}


class FakeProducer:
    def __init__(self, fail_on_attempts=None):
        self.fail_on_attempts = set(fail_on_attempts or [])
        self.sent_messages = []
        self.flushed = False
        self.closed = False

    def send(self, topic, payload):
        attempt_number = len(self.sent_messages) + 1
        self.sent_messages.append((topic, payload))
        should_fail = attempt_number in self.fail_on_attempts
        return FakeFuture(should_fail=should_fail)

    def flush(self):
        self.flushed = True

    def close(self):
        self.closed = True


class TestSensorSimulador(unittest.TestCase):
    def test_parse_args_defaults_preserve_original_behavior(self):
        args = sim.parse_args([])
        self.assertEqual(args.patient_id, sim.DEFAULT_PATIENT_ID)
        self.assertIsNone(args.max_samples)
        self.assertAlmostEqual(args.interval_seconds, sim.DEFAULT_INTERVAL_SECONDS)
        self.assertEqual(args.topic, sim.TOPIC_NAME)

    def test_parse_args_custom_cli_values(self):
        args = sim.parse_args(
            [
                "--patient-id",
                "PACIENTE-200",
                "--max-samples",
                "12",
                "--interval-seconds",
                "0.25",
                "--topic",
                "ecg_raw_test",
            ]
        )
        self.assertEqual(args.patient_id, "PACIENTE-200")
        self.assertEqual(args.max_samples, 12)
        self.assertAlmostEqual(args.interval_seconds, 0.25)
        self.assertEqual(args.topic, "ecg_raw_test")

    def test_parse_args_rejects_invalid_values(self):
        invalid_cases = [
            ["--max-samples", "0"],
            ["--max-samples", "-5"],
            ["--max-samples", "abc"],
            ["--interval-seconds", "-0.1"],
            ["--interval-seconds", "nan"],
            ["--patient-id", "   "],
            ["--topic", ""],
        ]
        for case in invalid_cases:
            with self.subTest(case=case):
                err_buf = io.StringIO()
                with redirect_stderr(err_buf):
                    with self.assertRaises(SystemExit) as ctx:
                        sim.parse_args(case)
                self.assertNotEqual(ctx.exception.code, 0)
                self.assertTrue(len(err_buf.getvalue().strip()) > 0)

    def test_run_sensor_respects_max_samples_and_releases_resources(self):
        producer = FakeProducer()
        sleeps = []
        out_buf = io.StringIO()

        with redirect_stdout(out_buf):
            stats = sim.run_sensor(
                patient_id="PACIENTE-A",
                max_samples=5,
                interval_seconds=0.05,
                topic_name="ecg_raw_test",
                producer=producer,
                signals=[0.11, 0.22, 0.33],
                sleep_fn=sleeps.append,
            )

        self.assertEqual(stats["attempted_samples"], 5)
        self.assertEqual(stats["confirmed_samples"], 5)
        self.assertEqual(stats["failed_samples"], 0)
        self.assertEqual(len(producer.sent_messages), 5)
        self.assertEqual(len(sleeps), 4)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)

        expected_values = [0.11, 0.22, 0.33, 0.11, 0.22]
        for (topic, payload), expected_val in zip(producer.sent_messages, expected_values):
            self.assertEqual(topic, "ecg_raw_test")
            self.assertEqual(payload["patient_id"], "PACIENTE-A")
            self.assertAlmostEqual(payload["ecg_value"], expected_val)
            self.assertIn("timestamp", payload)

    def test_run_sensor_supports_distinct_patients_without_editing_code(self):
        producer_a = FakeProducer()
        producer_b = FakeProducer()

        with redirect_stdout(io.StringIO()):
            sim.run_sensor(
                patient_id="PACIENTE-101",
                max_samples=2,
                interval_seconds=0,
                topic_name="ecg_raw_test",
                producer=producer_a,
                signals=[0.5, 0.6],
            )
            sim.run_sensor(
                patient_id="PACIENTE-202",
                max_samples=2,
                interval_seconds=0,
                topic_name="ecg_raw_test",
                producer=producer_b,
                signals=[0.5, 0.6],
            )

        ids_a = {payload["patient_id"] for _, payload in producer_a.sent_messages}
        ids_b = {payload["patient_id"] for _, payload in producer_b.sent_messages}
        self.assertEqual(ids_a, {"PACIENTE-101"})
        self.assertEqual(ids_b, {"PACIENTE-202"})

    def test_run_sensor_distinguishes_attempted_confirmed_and_failed(self):
        producer = FakeProducer(fail_on_attempts={2, 4})
        out_buf = io.StringIO()

        with redirect_stdout(out_buf):
            stats = sim.run_sensor(
                patient_id="PACIENTE-ERR",
                max_samples=5,
                interval_seconds=0,
                topic_name="ecg_raw_test",
                producer=producer,
                signals=[1.0, 2.0, 3.0, 4.0, 5.0],
            )

        self.assertEqual(stats["attempted_samples"], 5)
        self.assertEqual(stats["confirmed_samples"], 3)
        self.assertEqual(stats["failed_samples"], 2)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)
        self.assertIn("Fallo al confirmar muestra #2", out_buf.getvalue())
        self.assertIn("Fallo al confirmar muestra #4", out_buf.getvalue())


if __name__ == "__main__":
    unittest.main()