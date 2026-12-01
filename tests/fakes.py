"""In-memory test doubles for the Consumer's collaborators."""
from consumer.sources import RequestSource
from consumer.storage import WidgetStore


class FakeSource(RequestSource):
    def __init__(self, requests=()):
        self.requests = list(requests)
        self.completed = []

    def next_request(self):
        return self.requests.pop(0) if self.requests else None

    def complete(self, raw):
        self.completed.append(raw.source_id)


class FakeStore(WidgetStore):
    def __init__(self):
        self.widgets = {}

    def save(self, widget):
        self.widgets[widget.id] = widget

    def get(self, owner, widget_id):
        return self.widgets.get(widget_id)

    def delete(self, owner, widget_id):
        return self.widgets.pop(widget_id, None) is not None


class FakeClock:
    """A clock that advances only when sleep() is called."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds
