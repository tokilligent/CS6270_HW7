"""Unit tests for consumer.cli.

Argument validation: required/optional options, allowed choices, numeric ranges.
Source selection: exactly one of --request-bucket / --request-queue (neither, both, each one).
main() paths: usage error, normal run, run interrupted by Ctrl-C, request source cannot be opened.
Factories: one test per source and per storage strategy.
"""
import logging

import pytest
from click.testing import CliRunner

from consumer import cli
from botocore.exceptions import ClientError

from consumer.sources import S3RequestSource, SqsRequestSource
from consumer.storage import DynamoWidgetStore, S3WidgetStore


class FakeSqsClient:
    def __init__(self, error=None):
        self.error = error

    def get_queue_url(self, QueueName):
        if self.error:
            raise self.error
        return {"QueueUrl": f"https://sqs.example/{QueueName}"}


class FakeSession:
    sqs_error = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.clients = []

    def client(self, name):
        self.clients.append(name)
        return FakeSqsClient(self.sqs_error) if name == "sqs" else object()


@pytest.fixture(autouse=True)
def restore_root_logger():
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    for h in root.handlers[len(handlers):]:
        h.close()
    root.handlers, root.level = handlers, level


@pytest.fixture
def fake_aws(monkeypatch):
    """Replace boto3.Session and Consumer.run; record what main() passes to them."""
    calls = {"sessions": [], "runs": []}

    def session(**kwargs):
        calls["sessions"].append(FakeSession(**kwargs))
        return calls["sessions"][-1]

    monkeypatch.setattr(cli.boto3, "Session", session)
    monkeypatch.setattr(cli.Consumer, "run", lambda self, **kw: calls["runs"].append((self, kw)))
    return calls


def _invoke(*args):
    return CliRunner().invoke(cli.main, list(args))


# ---- argument validation ----

def test_help_lists_options():
    result = _invoke("--help")

    assert result.exit_code == 0
    for opt in ("--request-bucket", "--request-queue", "--storage", "--widget-bucket", "--table",
                "--poll-interval", "--max-runtime", "--max-idle", "--log-file"):
        assert opt in result.output


@pytest.mark.parametrize("source_args", [(), ("-rb", "req", "-rq", "queue")])
def test_exactly_one_request_source_is_required(fake_aws, source_args):
    result = _invoke(*source_args, "-s", "dynamodb")

    assert result.exit_code == 2
    assert "exactly one of --request-bucket and --request-queue" in result.output
    assert fake_aws["runs"] == []


def test_s3_storage_requires_widget_bucket(fake_aws):
    result = _invoke("-rb", "req", "-s", "s3")

    assert result.exit_code == 2
    assert "--widget-bucket is required" in result.output
    assert fake_aws["runs"] == []


def test_storage_must_be_a_known_strategy(fake_aws):
    result = _invoke("-rb", "req", "-s", "mysql")

    assert result.exit_code == 2
    assert fake_aws["runs"] == []


@pytest.mark.parametrize("option", ["-pi", "-mrt", "-mit"])
@pytest.mark.parametrize("value", ["-1", "abc"])
def test_time_options_reject_negative_or_non_numeric(fake_aws, option, value):
    result = _invoke("-rb", "req", "-s", "dynamodb", option, value)

    assert result.exit_code == 2
    assert fake_aws["runs"] == []


@pytest.mark.parametrize("ms, expected", [(0, None), (1, 0.001), (5000, 5.0)])
def test_ms_to_seconds(ms, expected):
    assert cli._ms_to_seconds(ms) == expected


# ---- factories ----

def test_build_source_s3():
    session = FakeSession()

    source = cli.build_source(session, request_bucket="req")

    assert isinstance(source, S3RequestSource)
    assert source._bucket == "req"
    assert session.clients == ["s3"]


def test_build_source_sqs():
    session = FakeSession()

    source = cli.build_source(session, request_queue="cs5270-requests")

    assert isinstance(source, SqsRequestSource)
    assert source._queue_url == "https://sqs.example/cs5270-requests"
    assert session.clients == ["sqs"]


@pytest.mark.parametrize("storage, expected_type, expected_client, expected_target", [
    ("s3", S3WidgetStore, "s3", ("_bucket", "web")),
    ("dynamodb", DynamoWidgetStore, "dynamodb", ("_table", "widgets")),
])
def test_build_store(storage, expected_type, expected_client, expected_target):
    session = FakeSession()

    store = cli.build_store(session, storage, "web", "widgets")

    assert isinstance(store, expected_type)
    assert getattr(store, expected_target[0]) == expected_target[1]
    assert session.clients == [expected_client]


# ---- main ----

def test_main_with_defaults(fake_aws, tmp_path):
    log_file = tmp_path / "c.log"

    result = _invoke("-rb", "req", "-wb", "web", "-l", str(log_file))

    assert result.exit_code == 0, result.output
    assert fake_aws["sessions"][0].kwargs == {"profile_name": None, "region_name": "us-east-1"}
    consumer, kwargs = fake_aws["runs"][0]
    assert kwargs == {"max_runtime": None, "max_idle": None}
    assert consumer._poll_interval == 0.1
    assert consumer._source._bucket == "req"
    assert isinstance(consumer._processor._store, S3WidgetStore)
    assert consumer._processor._store._bucket == "web"
    assert "Starting consumer" in log_file.read_text()


def test_main_with_all_options(fake_aws, tmp_path):
    log_file = tmp_path / "c.log"

    result = _invoke("-rb", "req", "-s", "dynamodb", "-dwt", "tbl", "-p", "prof", "-r", "us-west-2",
                     "-pi", "250", "-mrt", "5000", "-mit", "2000", "-l", str(log_file))

    assert result.exit_code == 0, result.output
    assert fake_aws["sessions"][0].kwargs == {"profile_name": "prof", "region_name": "us-west-2"}
    consumer, kwargs = fake_aws["runs"][0]
    assert kwargs == {"max_runtime": 5.0, "max_idle": 2.0}
    assert consumer._poll_interval == 0.25
    assert isinstance(consumer._processor._store, DynamoWidgetStore)
    assert consumer._processor._store._table == "tbl"


def test_main_with_request_queue(fake_aws, tmp_path):
    log_file = tmp_path / "c.log"

    result = _invoke("-rq", "cs5270-requests", "-s", "dynamodb", "-l", str(log_file))

    assert result.exit_code == 0, result.output
    consumer, _ = fake_aws["runs"][0]
    assert isinstance(consumer._source, SqsRequestSource)
    assert "source=sqs:cs5270-requests" in log_file.read_text()


def test_main_fails_cleanly_when_queue_does_not_exist(fake_aws, monkeypatch, tmp_path):
    error = ClientError({"Error": {"Code": "AWS.SimpleQueueService.NonExistentQueue"}}, "GetQueueUrl")
    monkeypatch.setattr(FakeSession, "sqs_error", error)
    log_file = tmp_path / "c.log"

    result = _invoke("-rq", "nope", "-s", "dynamodb", "-l", str(log_file))

    assert result.exit_code == 1
    assert "cannot open request source" in result.output
    assert fake_aws["runs"] == []
    assert "Cannot open request source" in log_file.read_text()


def test_main_stops_cleanly_on_ctrl_c(fake_aws, monkeypatch, tmp_path):
    def interrupted_run(self, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli.Consumer, "run", interrupted_run)
    log_file = tmp_path / "c.log"

    result = _invoke("-rb", "req", "-s", "dynamodb", "-l", str(log_file))

    assert result.exit_code == 0, result.output
    assert "Interrupted; stopping. 0 processed, 0 failed" in log_file.read_text()
