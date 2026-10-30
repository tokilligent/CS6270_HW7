"""Widget storage strategies: S3 bucket or DynamoDB table."""
import logging
import json
from abc import ABC, abstractmethod
from typing import Optional

from botocore.exceptions import ClientError

from .models import Widget

logger = logging.getLogger(__name__)


class WidgetStore(ABC):
    @abstractmethod
    def save(self, widget: Widget) -> None:
        """Create or overwrite a widget."""

    @abstractmethod
    def get(self, owner: str, widget_id: str) -> Optional[Widget]:
        """Return the widget, or None if it does not exist."""

    @abstractmethod
    def delete(self, owner: str, widget_id: str) -> bool:
        """Delete the widget. Returns False if it did not exist."""


def _is_not_found(error: ClientError) -> bool:
    return error.response["Error"]["Code"] in ("NoSuchKey", "404")


def owner_key_part(owner: str) -> str:
    return owner.replace(" ", "-").lower()


def s3_widget_key(owner: str, widget_id: str) -> str:
    return f"widgets/{owner_key_part(owner)}/{widget_id}"


class S3WidgetStore(WidgetStore):
    """Stores each widget as a JSON object at widgets/{owner}/{widget id}."""

    def __init__(self, s3_client, bucket: str):
        self._s3 = s3_client
        self._bucket = bucket

    def save(self, widget: Widget) -> None:
        key = s3_widget_key(widget.owner, widget.id)
        self._s3.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=widget.to_json().encode("utf-8"),
            ContentType="application/json",
        )
        logger.info("Stored widget %s in s3://%s/%s", widget.id, self._bucket, key)

    def get(self, owner: str, widget_id: str) -> Optional[Widget]:
        try:
            obj = self._s3.get_object(Bucket=self._bucket, Key=s3_widget_key(owner, widget_id))
        except ClientError as e:
            if _is_not_found(e):
                return None
            raise
        return Widget.from_dict(json.loads(obj["Body"].read()))

    def delete(self, owner: str, widget_id: str) -> bool:
        key = s3_widget_key(owner, widget_id)
        # S3 deletes succeed whether or not the key exists, so check first.
        try:
            self._s3.head_object(Bucket=self._bucket, Key=key)
        except ClientError as e:
            if _is_not_found(e):
                return False
            raise
        self._s3.delete_object(Bucket=self._bucket, Key=key)
        logger.info("Deleted widget %s from s3://%s/%s", widget_id, self._bucket, key)
        return True


class DynamoWidgetStore(WidgetStore):
    """Stores each widget as an item, one DynamoDB attribute per widget property."""

    KEY_ATTRIBUTE = "id"
    RESERVED = {"id", "owner", "label", "description"}

    def __init__(self, dynamodb_client, table: str):
        self._ddb = dynamodb_client
        self._table = table

    def save(self, widget: Widget) -> None:
        self._ddb.put_item(TableName=self._table, Item=self.to_item(widget))
        logger.info("Stored widget %s in DynamoDB table %s", widget.id, self._table)

    def get(self, owner: str, widget_id: str) -> Optional[Widget]:
        resp = self._ddb.get_item(TableName=self._table, Key=self._key(widget_id))
        return self.from_item(resp["Item"]) if "Item" in resp else None

    def delete(self, owner: str, widget_id: str) -> bool:
        resp = self._ddb.delete_item(TableName=self._table, Key=self._key(widget_id),
                                     ReturnValues="ALL_OLD")
        if "Attributes" not in resp:
            return False
        logger.info("Deleted widget %s from DynamoDB table %s", widget_id, self._table)
        return True

    @classmethod
    def _key(cls, widget_id: str) -> dict:
        return {cls.KEY_ATTRIBUTE: {"S": widget_id}}

    @classmethod
    def from_item(cls, item: dict) -> Widget:
        # Each attribute is a one-entry dict like {"S": "red"}; take its value.
        values = {name: next(iter(typed.values())) for name, typed in item.items()}
        return Widget(
            id=values.pop(cls.KEY_ATTRIBUTE),
            owner=values.pop("owner"),
            label=values.pop("label", None),
            description=values.pop("description", None),
            other_attributes=values,
        )

    @classmethod
    def to_item(cls, widget: Widget) -> dict:
        item = {
            cls.KEY_ATTRIBUTE: {"S": widget.id},
            "owner": {"S": widget.owner},
        }
        if widget.label is not None:
            item["label"] = {"S": widget.label}
        if widget.description is not None:
            item["description"] = {"S": widget.description}
        for name, value in widget.other_attributes.items():
            if name in cls.RESERVED:
                logger.warning(
                    "Widget %s: other attribute '%s' clashes with a core attribute; skipped",
                    widget.id, name,
                )
                continue
            if value is not None:
                item[name] = {"S": value}
        return item
