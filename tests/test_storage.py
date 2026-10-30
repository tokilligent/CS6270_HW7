"""Unit tests for consumer.storage.

owner_key_part: partitions of owner strings (case, number/placement of spaces).
DynamoWidgetStore.to_item paths: optional fields present/absent, attribute value present/None,
attribute name reserved/not reserved.
save(): success path (request sent to AWS) and error path (ClientError propagates).
"""
import io
import json
import logging
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import ANY

from consumer.models import Widget
from consumer.storage import DynamoWidgetStore, S3WidgetStore, owner_key_part, s3_widget_key

WIDGET = Widget(id="w-1", owner="Mary Matthews", label="CI", description="desc",
                other_attributes={"color": "red", "width-unit": "cm"})


def _body(text):
    data = text.encode("utf-8")
    return StreamingBody(io.BytesIO(data), len(data))


@pytest.mark.parametrize("owner, expected", [
    ("henry", "henry"),                       # already lower case, no spaces
    ("HENRY", "henry"),                       # upper case
    ("Sue Smith", "sue-smith"),               # one space
    ("Mary Ann Matthews", "mary-ann-matthews"),  # several spaces
    ("Mary  Matthews", "mary--matthews"),     # consecutive spaces
    (" Sue ", "-sue-"),                       # leading/trailing spaces
])
def test_owner_key_part(owner, expected):
    assert owner_key_part(owner) == expected


def test_s3_widget_key():
    assert s3_widget_key("Sue Smith", "abc-123") == "widgets/sue-smith/abc-123"


# ---- S3WidgetStore ----

def test_s3_store_puts_object_at_owner_key(s3_stub):
    client, stub = s3_stub
    stub.add_response("put_object", {}, {
        "Bucket": "web", "Key": "widgets/mary-matthews/w-1",
        "Body": ANY, "ContentType": "application/json",
    })

    S3WidgetStore(client, "web").save(WIDGET)

    # Stubber verified the parameters; the fixture verifies the call was made.


def test_s3_store_body_is_widget_json():
    client = Mock()

    S3WidgetStore(client, "web").save(WIDGET)

    client.put_object.assert_called_once()
    assert json.loads(client.put_object.call_args.kwargs["Body"]) == WIDGET.to_dict()


def test_s3_store_propagates_errors(s3_stub):
    client, stub = s3_stub
    stub.add_client_error("put_object", service_error_code="NoSuchBucket", http_status_code=404)

    with pytest.raises(ClientError):
        S3WidgetStore(client, "web").save(WIDGET)


S3_KEY = {"Bucket": "web", "Key": "widgets/mary-matthews/w-1"}


def test_s3_get_returns_stored_widget(s3_stub):
    client, stub = s3_stub
    stub.add_response("get_object", {"Body": _body(WIDGET.to_json())}, S3_KEY)

    widget = S3WidgetStore(client, "web").get("Mary Matthews", "w-1")

    assert widget == WIDGET


@pytest.mark.parametrize("code", ["NoSuchKey", "404"])
def test_s3_get_returns_none_when_missing(s3_stub, code):
    client, stub = s3_stub
    stub.add_client_error("get_object", service_error_code=code, http_status_code=404,
                          expected_params=S3_KEY)

    assert S3WidgetStore(client, "web").get("Mary Matthews", "w-1") is None


def test_s3_get_propagates_other_errors(s3_stub):
    client, stub = s3_stub
    stub.add_client_error("get_object", service_error_code="AccessDenied", http_status_code=403)

    with pytest.raises(ClientError):
        S3WidgetStore(client, "web").get("Mary Matthews", "w-1")


def test_s3_delete_existing_widget(s3_stub):
    client, stub = s3_stub
    stub.add_response("head_object", {}, S3_KEY)
    stub.add_response("delete_object", {}, S3_KEY)

    assert S3WidgetStore(client, "web").delete("Mary Matthews", "w-1") is True


def test_s3_delete_missing_widget_returns_false_without_deleting(s3_stub):
    client, stub = s3_stub
    stub.add_client_error("head_object", service_error_code="404", http_status_code=404,
                          expected_params=S3_KEY)

    assert S3WidgetStore(client, "web").delete("Mary Matthews", "w-1") is False
    # The fixture fails the test if delete_object were called (no response queued).


def test_s3_delete_propagates_other_errors(s3_stub):
    client, stub = s3_stub
    stub.add_client_error("head_object", service_error_code="403", http_status_code=403)

    with pytest.raises(ClientError):
        S3WidgetStore(client, "web").delete("Mary Matthews", "w-1")


# ---- DynamoWidgetStore ----

def test_dynamo_item_has_one_attribute_per_property():
    item = DynamoWidgetStore.to_item(WIDGET)

    assert item == {
        "id": {"S": "w-1"},
        "owner": {"S": "Mary Matthews"},
        "label": {"S": "CI"},
        "description": {"S": "desc"},
        "color": {"S": "red"},
        "width-unit": {"S": "cm"},
    }


def test_dynamo_item_with_only_required_properties():
    item = DynamoWidgetStore.to_item(Widget(id="w-2", owner="Sue Smith"))

    assert item == {"id": {"S": "w-2"}, "owner": {"S": "Sue Smith"}}


def test_dynamo_item_keeps_empty_strings():
    widget = Widget(id="w-3", owner="Sue Smith", label="", description="",
                    other_attributes={"note": ""})

    item = DynamoWidgetStore.to_item(widget)

    assert item == {"id": {"S": "w-3"}, "owner": {"S": "Sue Smith"}, "label": {"S": ""},
                    "description": {"S": ""}, "note": {"S": ""}}


def test_dynamo_item_omits_attributes_with_no_value():
    widget = Widget(id="w-4", owner="Sue Smith", other_attributes={"note": None, "size": "5"})

    item = DynamoWidgetStore.to_item(widget)

    assert item == {"id": {"S": "w-4"}, "owner": {"S": "Sue Smith"}, "size": {"S": "5"}}


@pytest.mark.parametrize("name", ["id", "owner", "label", "description"])
def test_dynamo_item_skips_attribute_that_clashes_with_core_property(name, caplog):
    widget = Widget(id="w-5", owner="Sue Smith", label="L", description="D",
                    other_attributes={name: "clash"})

    with caplog.at_level(logging.WARNING):
        item = DynamoWidgetStore.to_item(widget)

    assert item == {"id": {"S": "w-5"}, "owner": {"S": "Sue Smith"},
                    "label": {"S": "L"}, "description": {"S": "D"}}
    assert [r.levelno for r in caplog.records] == [logging.WARNING]
    assert f"'{name}'" in caplog.records[0].getMessage()


def test_dynamo_store_puts_item(ddb_stub):
    client, stub = ddb_stub
    stub.add_response("put_item", {},
                      {"TableName": "widgets", "Item": DynamoWidgetStore.to_item(WIDGET)})

    DynamoWidgetStore(client, "widgets").save(WIDGET)

    # Stubber verified the parameters; the fixture verifies the call was made.


def test_dynamo_store_propagates_errors(ddb_stub):
    client, stub = ddb_stub
    stub.add_client_error("put_item", service_error_code="ResourceNotFoundException",
                          http_status_code=400)

    with pytest.raises(ClientError):
        DynamoWidgetStore(client, "widgets").save(WIDGET)


DDB_KEY = {"TableName": "widgets", "Key": {"id": {"S": "w-1"}}}


@pytest.mark.parametrize("widget", [
    WIDGET,
    Widget(id="w-1", owner="Sue Smith"),
    Widget(id="w-1", owner="Sue Smith", label="", other_attributes={"note": ""}),
])
def test_dynamo_from_item_round_trips_to_item(widget):
    assert DynamoWidgetStore.from_item(DynamoWidgetStore.to_item(widget)) == widget


def test_dynamo_from_item_reads_non_string_attributes():
    item = {"id": {"S": "w-1"}, "owner": {"S": "Sue Smith"}, "size": {"N": "5"}}

    widget = DynamoWidgetStore.from_item(item)

    assert widget == Widget(id="w-1", owner="Sue Smith", other_attributes={"size": "5"})


def test_dynamo_get_returns_stored_widget(ddb_stub):
    client, stub = ddb_stub
    stub.add_response("get_item", {"Item": DynamoWidgetStore.to_item(WIDGET)}, DDB_KEY)

    widget = DynamoWidgetStore(client, "widgets").get("Mary Matthews", "w-1")

    assert widget == WIDGET


def test_dynamo_get_returns_none_when_missing(ddb_stub):
    client, stub = ddb_stub
    stub.add_response("get_item", {}, DDB_KEY)

    assert DynamoWidgetStore(client, "widgets").get("Mary Matthews", "w-1") is None


@pytest.mark.parametrize("response, expected", [
    ({"Attributes": DynamoWidgetStore.to_item(WIDGET)}, True),  # item existed
    ({}, False),                                                 # nothing to delete
])
def test_dynamo_delete(ddb_stub, response, expected):
    client, stub = ddb_stub
    stub.add_response("delete_item", response, {**DDB_KEY, "ReturnValues": "ALL_OLD"})

    assert DynamoWidgetStore(client, "widgets").delete("Mary Matthews", "w-1") is expected


def test_dynamo_get_propagates_errors(ddb_stub):
    client, stub = ddb_stub
    stub.add_client_error("get_item", service_error_code="ResourceNotFoundException",
                          http_status_code=400)

    with pytest.raises(ClientError):
        DynamoWidgetStore(client, "widgets").get("Mary Matthews", "w-1")


def test_dynamo_delete_propagates_errors(ddb_stub):
    client, stub = ddb_stub
    stub.add_client_error("delete_item", service_error_code="ResourceNotFoundException",
                          http_status_code=400)

    with pytest.raises(ClientError):
        DynamoWidgetStore(client, "widgets").delete("Mary Matthews", "w-1")
