import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest.mock import patch

from jobs.cli import main
from jobs.timing import report_execution_time
from jobs.validations.engine.validation import main as validation_main


class ExecutionTimingTests(unittest.TestCase):
    @patch("jobs.timing.perf_counter", side_effect=[100.0, 232.34])
    def test_reports_elapsed_minutes_and_seconds_after_command_output(self, clock):
        output = StringIO()
        with redirect_stdout(output), report_execution_time():
            print("Completed")

        self.assertEqual(output.getvalue(), "Completed\nExecution time: 2m 12.34s\n")
        self.assertEqual(clock.call_count, 2)

    def test_formats_minute_boundaries_and_long_durations(self):
        for elapsed, expected in (
            (0.0, "0m 00.00s"),
            (59.994, "0m 59.99s"),
            (59.999, "1m 00.00s"),
            (60.0, "1m 00.00s"),
            (125.25, "2m 05.25s"),
            (3600.0, "60m 00.00s"),
        ):
            with self.subTest(elapsed=elapsed):
                with (
                    patch("jobs.timing.perf_counter", side_effect=[0.0, elapsed]),
                    redirect_stdout(StringIO()) as output,
                    report_execution_time(),
                ):
                    pass
                self.assertEqual(output.getvalue(), f"Execution time: {expected}\n")

    @patch("jobs.timing.perf_counter", side_effect=[100.0, 102.5])
    def test_nested_commands_only_report_the_outer_execution_time(self, clock):
        output = StringIO()
        with redirect_stdout(output), report_execution_time(), report_execution_time():
            print("Nested command")

        self.assertEqual(output.getvalue().count("Execution time:"), 1)
        self.assertTrue(output.getvalue().endswith("Execution time: 0m 02.50s\n"))
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[100.0, 102.5, 200.0, 201.0])
    def test_failure_keeps_original_exception_and_resets_timing_state(self, clock):
        output = StringIO()
        failure = RuntimeError("Spark failed")
        with redirect_stdout(output):
            with self.assertRaises(RuntimeError) as raised, report_execution_time():
                raise failure
            with report_execution_time():
                pass

        self.assertIs(raised.exception, failure)
        self.assertEqual(
            output.getvalue(),
            "Execution time: 0m 02.50s\nExecution time: 0m 01.00s\n",
        )
        self.assertEqual(clock.call_count, 4)

    def test_interrupted_commands_also_report_elapsed_time(self):
        for error in (KeyboardInterrupt(), SystemExit(7)):
            with (
                self.subTest(error=type(error).__name__),
                patch("jobs.timing.perf_counter", side_effect=[10.0, 11.0]),
                redirect_stdout(StringIO()) as output,
            ):
                with self.assertRaises(type(error)) as raised, report_execution_time():
                    raise error
                self.assertIs(raised.exception, error)
                self.assertEqual(output.getvalue(), "Execution time: 0m 01.00s\n")


class CommandTimingTests(unittest.TestCase):
    def test_all_spark_job_subcommands_report_execution_time(self):
        commands = (
            ["create-table", "operaciones_titular"],
            ["sync-tables"],
            ["sync_tables"],
            ["drop-table", "operaciones_titular"],
            ["drop-tables", "raw"],
            ["truncate", "raw"],
            ["generate-data", "di001", "--row-count", "1"],
            [
                "generate-fixed-width",
                "--entity",
                "1234",
                "--module",
                "I",
                "--date",
                "20261224",
                "--records",
                "1",
            ],
            ["ingest"],
            ["merge", "di001"],
            ["validate-modules", "--date", "20261224"],
            ["consolidate", "--date", "20261224", "--module", "Modulo_I"],
        )
        for argv in commands:
            with (
                self.subTest(command=argv[0]),
                patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5]),
                patch("jobs.cli.load_env_file"),
                patch("jobs.cli._run_command", return_value=0) as run,
                redirect_stdout(StringIO()) as output,
            ):
                self.assertEqual(main(argv), 0)
                run.assert_called_once()
                self.assertEqual(run.call_args.args[0].command, argv[0])
                self.assertEqual(output.getvalue(), "Execution time: 0m 02.50s\n")

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch("jobs.cli.consolidate_module", return_value={})
    def test_consolidation_reports_execution_time(self, consolidate, clock):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(
                main(["consolidate", "--date", "20260320", "--module", "Modulo_I"]),
                0,
            )

        consolidate.assert_called_once()
        self.assertEqual(output.getvalue().count("Execution time:"), 1)
        self.assertTrue(output.getvalue().endswith("Execution time: 0m 02.50s\n"))
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch("jobs.validations.engine.validation.run_formulas")
    @patch("jobs.validations.engine.validation.create_spark_session")
    def test_validation_subcommand_reports_only_one_summary(
        self, create_session, run_formulas, clock
    ):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["validate-modules", "--date", "20261224"]), 0)

        create_session.return_value.stop.assert_called_once_with()
        run_formulas.assert_called_once()
        self.assertEqual(output.getvalue().count("Execution time:"), 1)
        self.assertTrue(output.getvalue().endswith("Execution time: 0m 02.50s\n"))
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch("jobs.validations.engine.validation.run_formulas")
    @patch("jobs.validations.engine.validation.create_spark_session")
    def test_direct_validation_entry_point_reports_execution_time(
        self, create_session, run_formulas, clock
    ):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(
                validation_main(["rules.csv", "--date", "20261224"]), 0
            )

        create_session.return_value.stop.assert_called_once_with()
        run_formulas.assert_called_once()
        self.assertTrue(output.getvalue().endswith("Execution time: 0m 02.50s\n"))
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch(
        "jobs.validations.engine.validation.create_spark_session",
        side_effect=RuntimeError("Cannot connect to Spark"),
    )
    def test_spark_startup_failure_still_reports_execution_time(
        self, create_session, clock
    ):
        with (
            redirect_stdout(StringIO()) as output,
            self.assertRaisesRegex(RuntimeError, "Cannot connect to Spark"),
        ):
            validation_main(["rules.csv", "--date", "20261224"])

        self.assertEqual(output.getvalue(), "Execution time: 0m 02.50s\n")
        create_session.assert_called_once_with()
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch("jobs.cli.consolidate_module", side_effect=RuntimeError("Spark job failed"))
    def test_failed_job_still_reports_execution_time(self, consolidate, clock):
        with (
            redirect_stdout(StringIO()) as output,
            self.assertRaisesRegex(RuntimeError, "Spark job failed"),
        ):
            main(["consolidate", "--date", "20261224", "--module", "Modulo_I"])

        self.assertEqual(output.getvalue(), "Execution time: 0m 02.50s\n")
        consolidate.assert_called_once()
        self.assertEqual(clock.call_count, 2)

    @patch("jobs.timing.perf_counter", side_effect=[10.0, 12.5])
    @patch("jobs.cli.submit_validation", return_value=3)
    def test_execution_timing_does_not_change_return_code(self, submit, clock):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["validate-modules", "--date", "20261224"]), 3)

        self.assertEqual(output.getvalue(), "Execution time: 0m 02.50s\n")
        submit.assert_called_once()
        self.assertEqual(clock.call_count, 2)

    def test_help_and_argument_errors_do_not_report_execution_time(self):
        for argv in (["--help"], ["truncate"], ["unknown-command"]):
            with (
                self.subTest(argv=argv),
                patch("jobs.timing.perf_counter") as clock,
                redirect_stdout(StringIO()) as output,
                redirect_stderr(StringIO()),
            ):
                with self.assertRaises(SystemExit):
                    main(argv)
                clock.assert_not_called()
                self.assertNotIn("Execution time:", output.getvalue())
