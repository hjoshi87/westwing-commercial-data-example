"""Mockable paginated GET transport. No vendor URLs, auth or network client."""

import random
import time
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime

from .contracts import text, validate_product


@dataclass
class Response:
    status: int
    body: object = None
    headers: dict = field(default_factory=dict)


class RestAdapter:
    """transport(cursor=..., timeout=...) represents one GET request.

    Credentials belong in the future transport implementation. This adapter does
    not log headers, bodies, exception details, credentials or URLs.
    """

    def __init__(self, transport, *, timeout=30, max_pages=100, max_retries=3,
                 base_delay=1, max_delay=60, sleep=time.sleep, clock=time.time,
                 jitter=random.random):
        if (timeout <= 0 or max_pages < 1 or max_retries < 0
                or base_delay < 0 or max_delay < base_delay):
            raise ValueError("invalid HTTP limits")
        self.transport, self.timeout = transport, timeout
        self.max_pages, self.max_retries = max_pages, max_retries
        self.base_delay, self.max_delay = base_delay, max_delay
        self.sleep, self.clock, self.jitter = sleep, clock, jitter

    def retry_delay(self, headers, attempt):
        retry_after = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
        if retry_after is not None:
            try:
                delay = float(retry_after)
            except (TypeError, ValueError):
                try:
                    delay = parsedate_to_datetime(retry_after).timestamp() - self.clock()
                except (TypeError, ValueError, OverflowError):
                    delay = None
            if delay is not None:
                # Do not retry before Retry-After or wait without a bound.
                if delay > self.max_delay or delay != delay:
                    raise RuntimeError("Retry-After exceeds retry budget")
                return max(0, delay)
        return min(self.max_delay, self.base_delay * (2 ** attempt) + self.jitter())

    def get_page(self, cursor):
        for attempt in range(self.max_retries + 1):
            try:
                response = self.transport(cursor=cursor, timeout=self.timeout)
            except (TimeoutError, ConnectionError):
                response = Response(503)
            if not isinstance(response, Response) or type(response.status) is not int:
                raise ValueError("malformed HTTP response")
            if response.status == 200:
                return response.body
            transient = response.status == 429 or 500 <= response.status <= 599
            if not transient:
                # Includes auth failures: fail fast, no imaginary credential refresh.
                raise RuntimeError(f"permanent HTTP failure ({response.status})")
            if attempt == self.max_retries:
                raise RuntimeError("HTTP retries exhausted")
            self.sleep(self.retry_delay(response.headers, attempt))
        raise AssertionError("unreachable")

    def iter_products(self):
        """Stream validated pages; commit ONLY after successful exhaustion.

        A later page/count error can occur after earlier records were yielded.
        Persist raw pages as an incomplete run, then publish its manifest last.
        SKU/cursor sets enforce uniqueness; no second full product list is built.
        The injected transport must honor timeout and return immutable page data.
        """
        skus, cursors = set(), set()
        cursor, expected_count, actual_count = None, None, 0
        for page_number in range(1, self.max_pages + 1):
            page = self.get_page(cursor)
            if (not isinstance(page, dict) or page.get("complete") is not True
                    or not isinstance(page.get("items"), list) or "next_cursor" not in page):
                raise ValueError("malformed or incomplete page")
            if "expected_count" in page:
                count = page["expected_count"]
                if (type(count) is not int or count < 0
                        or expected_count is not None and count != expected_count):
                    raise ValueError("inconsistent expected count")
                expected_count = count
            for product in page["items"]:
                validate_product(product)
                if product["sku"] in skus:
                    raise ValueError("duplicate SKU across pages")
                skus.add(product["sku"])
                actual_count += 1
                yield product
            cursor = page["next_cursor"]
            if cursor is None:
                if expected_count is not None and actual_count != expected_count:
                    raise ValueError("HTTP extraction count mismatch")
                # Terminal pagination does not prove a consistent source snapshot.
                return
            if not text(cursor) or cursor in cursors:
                raise ValueError("invalid or repeated cursor")
            cursors.add(cursor)
        raise ValueError("maximum page limit exceeded")
