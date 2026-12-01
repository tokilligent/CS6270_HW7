"""Request sources: where Widget Requests come from.

The Consumer only depends on the RequestSource interface, so a different
source (S3 bucket or SQS queue) can be chosen at runtime.
"""
import logging
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from typing import Optional

from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


@dataclass
class RawRequest:
    """An unparsed request plus an identifier for where it came from."""
    source_id: str
    body: str
    receipt_handle: Optional[str] = None  # set for SQS messages


class RequestSource(ABC):
    @abstractmethod
    def next_request(self) -> Optional[RawRequest]:
        """Return the next request, or None if none is available."""

    def complete(self, raw: RawRequest) -> None:
        """Called once a request has been handled. Sources that remove a request
        on retrieval (S3) need do nothing; queue sources delete the message here."""


class S3RequestSource(RequestSource):
    """Reads requests one at a time from an S3 bucket, smallest key first."""

    def __init__(self, s3_client, bucket: str):
        self._s3 = s3_client
        self._bucket = bucket

    def next_request(self) -> Optional[RawRequest]:
        key = self._first_key()
        if key is None:
            return None

        try:
            obj = self._s3.get_object(Bucket=self._bucket, Key=key)
        except ClientError as e:
            # Another consumer may have taken it between the list and the get.
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                logger.debug("Request %s disappeared before it could be read", key)
                return None
            raise
        body = obj["Body"].read().decode("utf-8")

        self._s3.delete_object(Bucket=self._bucket, Key=key)
        logger.debug("Retrieved and deleted request s3://%s/%s", self._bucket, key)
        return RawRequest(source_id=key, body=body)

    def _first_key(self) -> Optional[str]:
        # S3 lists keys in ascending UTF-8 order, so MaxKeys=1 gives the smallest.
        resp = self._s3.list_objects_v2(Bucket=self._bucket, MaxKeys=1)
        contents = resp.get("Contents", [])
        return contents[0]["Key"] if contents else None


class SqsRequestSource(RequestSource):
    """Reads requests from an SQS queue.

    Each receive asks for up to MAX_MESSAGES messages; the extras are cached and
    returned by later calls, so the queue is only polled when the cache is empty.
    A message is deleted (by receipt handle) only when complete() is called,
    i.e. after the Consumer has processed it.
    """

    MAX_MESSAGES = 10

    def __init__(self, sqs_client, queue_name: str, wait_time: int = 1):
        self._sqs = sqs_client
        self._queue_name = queue_name
        self._wait_time = wait_time  # long polling, seconds (0-20)
        self._queue_url = sqs_client.get_queue_url(QueueName=queue_name)["QueueUrl"]
        self._cache = deque()

    def next_request(self) -> Optional[RawRequest]:
        if not self._cache:
            self._fill_cache()
        return self._cache.popleft() if self._cache else None

    def complete(self, raw: RawRequest) -> None:
        self._sqs.delete_message(QueueUrl=self._queue_url, ReceiptHandle=raw.receipt_handle)
        logger.debug("Deleted message %s from queue %s", raw.source_id, self._queue_name)

    def _fill_cache(self) -> None:
        resp = self._sqs.receive_message(
            QueueUrl=self._queue_url,
            MaxNumberOfMessages=self.MAX_MESSAGES,
            WaitTimeSeconds=self._wait_time,
        )
        messages = resp.get("Messages", [])
        for m in messages:
            self._cache.append(RawRequest(source_id=m["MessageId"], body=m["Body"],
                                          receipt_handle=m["ReceiptHandle"]))
        if messages:
            logger.debug("Received %d message(s) from queue %s", len(messages), self._queue_name)
