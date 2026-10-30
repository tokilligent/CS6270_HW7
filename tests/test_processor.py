"""Unit tests for consumer.processor.RequestProcessor.

process() paths: create; update of existing / missing widget; delete of existing / missing
widget; store error propagates.
"""
import logging

import pytest
from botocore.exceptions import ClientError

from consumer.models import Attribute, RequestType, Widget, WidgetRequest, parse_request
from consumer.processor import RequestProcessor
from tests.fakes import FakeStore

EXISTING = Widget(id="w1", owner="Sue Smith", label="old", description="desc",
                  other_attributes={"color": "red", "size": "5"})


def _request(request_type, **kwargs):
    return WidgetRequest(request_type, "req-1", "w1", "Sue Smith", **kwargs)


def _store_with(*widgets):
    store = FakeStore()
    for w in widgets:
        store.save(w)
    return store


def _warnings(caplog):
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def test_create_request_saves_widget(create_request_json, caplog):
    store = FakeStore()
    request = parse_request(create_request_json)

    with caplog.at_level(logging.INFO):
        RequestProcessor(store).process(request)

    assert store.widgets == {request.widget_id: request.to_widget()}
    assert [r.levelno for r in caplog.records] == [logging.INFO]
    assert request.request_id in caplog.records[0].getMessage()


def test_update_existing_widget_saves_changes(caplog):
    store = _store_with(EXISTING)
    request = _request(RequestType.UPDATE, label="new",
                       other_attributes=[Attribute("color", ""), Attribute("vendor", "ACME")])

    with caplog.at_level(logging.INFO):
        RequestProcessor(store).process(request)

    assert store.widgets == {"w1": Widget(id="w1", owner="Sue Smith", label="new",
                                          description="desc",
                                          other_attributes={"size": "5", "vendor": "ACME"})}
    assert _warnings(caplog) == []


def test_update_missing_widget_logs_warning_and_saves_nothing(caplog):
    store = FakeStore()

    with caplog.at_level(logging.INFO):
        RequestProcessor(store).process(_request(RequestType.UPDATE, label="new"))

    assert store.widgets == {}
    warnings = _warnings(caplog)
    assert len(warnings) == 1
    assert "update" in warnings[0] and "w1" in warnings[0] and "req-1" in warnings[0]


def test_delete_existing_widget_removes_it(caplog):
    other = Widget(id="w2", owner="Sue Smith")
    store = _store_with(EXISTING, other)

    with caplog.at_level(logging.INFO):
        RequestProcessor(store).process(_request(RequestType.DELETE))

    assert store.widgets == {"w2": other}
    assert _warnings(caplog) == []


def test_delete_missing_widget_logs_warning(caplog):
    other = Widget(id="w2", owner="Sue Smith")
    store = _store_with(other)

    with caplog.at_level(logging.INFO):
        RequestProcessor(store).process(_request(RequestType.DELETE))

    assert store.widgets == {"w2": other}
    warnings = _warnings(caplog)
    assert len(warnings) == 1
    assert "delete" in warnings[0] and "w1" in warnings[0] and "req-1" in warnings[0]


@pytest.mark.parametrize("request_type", list(RequestType))
def test_store_errors_propagate(request_type):
    class FailingStore(FakeStore):
        def _fail(self, *args):
            raise ClientError({"Error": {"Code": "InternalError"}}, "Operation")
        save = get = delete = _fail

    with pytest.raises(ClientError):
        RequestProcessor(FailingStore()).process(_request(request_type))
