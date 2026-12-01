"""Unit tests for consumer.sources.SqsRequestSource.

Construction: queue URL looked up by name; unknown queue -> error raised.
next_request paths: cache empty + queue empty -> None; cache empty + n messages (1, 10)
-> receive once, return first, cache the rest; cache non-empty -> no receive call.
complete: deletes by receipt handle; delete error propagates.
Base RequestSource.complete (S3) is a no-op.
"""
import pytest
from botocore.exceptions import ClientError

from consumer.sources import RawRequest, S3RequestSource, SqsRequestSource

QUEUE = "cs5270-requests"
URL = "https://sqs.us-east-1.amazonaws.com/123456789012/cs5270-requests"
RECEIVE_PARAMS = {"QueueUrl": URL, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 1}


def _msg(i):
    return {"MessageId": f"m{i}", "ReceiptHandle": f"rh{i}", "Body": f'{{"n":{i}}}'}


def _raw(i):
    return RawRequest(source_id=f"m{i}", body=f'{{"n":{i}}}', receipt_handle=f"rh{i}")


def _source(stub, client):
    stub.add_response("get_queue_url", {"QueueUrl": URL}, {"QueueName": QUEUE})
    return SqsRequestSource(client, QUEUE)


def test_unknown_queue_raises(sqs_stub):
    client, stub = sqs_stub
    stub.add_client_error("get_queue_url", service_error_code="AWS.SimpleQueueService.NonExistentQueue",
                          http_status_code=400)

    with pytest.raises(ClientError):
        SqsRequestSource(client, QUEUE)


@pytest.mark.parametrize("response", [{}, {"Messages": []}])
def test_returns_none_when_queue_empty(sqs_stub, response):
    client, stub = sqs_stub
    source = _source(stub, client)
    stub.add_response("receive_message", response, RECEIVE_PARAMS)

    assert source.next_request() is None


def test_single_message(sqs_stub):
    client, stub = sqs_stub
    source = _source(stub, client)
    stub.add_response("receive_message", {"Messages": [_msg(0)]}, RECEIVE_PARAMS)

    assert source.next_request() == _raw(0)


def test_caches_batch_and_receives_again_only_when_cache_empty(sqs_stub):
    client, stub = sqs_stub
    source = _source(stub, client)
    stub.add_response("receive_message", {"Messages": [_msg(i) for i in range(10)]}, RECEIVE_PARAMS)
    stub.add_response("receive_message", {}, RECEIVE_PARAMS)

    results = [source.next_request() for _ in range(10)]
    assert results == [_raw(i) for i in range(10)]  # one receive served all ten, in order
    assert source.next_request() is None  # second receive happens only now


def test_complete_deletes_by_receipt_handle(sqs_stub):
    client, stub = sqs_stub
    source = _source(stub, client)
    stub.add_response("delete_message", {}, {"QueueUrl": URL, "ReceiptHandle": "rh3"})

    source.complete(_raw(3))


def test_complete_error_propagates(sqs_stub):
    client, stub = sqs_stub
    source = _source(stub, client)
    stub.add_client_error("delete_message", service_error_code="ReceiptHandleIsInvalid",
                          http_status_code=400)

    with pytest.raises(ClientError):
        source.complete(_raw(3))


def test_s3_source_complete_is_a_noop(s3_stub):
    client, _ = s3_stub

    S3RequestSource(client, "bucket").complete(RawRequest("k", "{}"))  # no S3 call expected
