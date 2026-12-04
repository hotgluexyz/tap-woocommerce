"""Tests for tap_woocommerce.client."""

import pytest
import requests
from hotglue_etl_exceptions import InvalidCredentialsError

from tap_woocommerce.client import (
    WooCommerceStream,
    RetriableAPIError,
    RetriableInvalidCredentialsError,
)
from tap_woocommerce.tap import TapWooCommerce

TEST_KEY = "ck_test_key_001"
TEST_SECRET = "cs_test_secret_001"


class _ProbeStream(WooCommerceStream):
    name = "coupons"
    path = "coupons"
    primary_keys = ["id"]
    schema = {"type": "object", "properties": {"id": {"type": "integer"}}}


@pytest.fixture
def stream():
    config = {
        "site_url": "https://example.test",
        "consumer_key": TEST_KEY,
        "consumer_secret": TEST_SECRET,
        "start_date": "2020-01-01T00:00:00.000Z",
    }
    return _ProbeStream(tap=TapWooCommerce(config=config))


def _assert_no_credentials(message: str) -> None:
    assert TEST_KEY not in message
    assert TEST_SECRET not in message


def _url_with_query_creds() -> str:
    return (
        "https://example.test/wp-json/wc/v3/coupons?"
        f"consumer_key={TEST_KEY}&consumer_secret={TEST_SECRET}"
    )


def test_validate_response_redacts_credentials_from_403_error(stream):
    url = _url_with_query_creds()
    body = (
        f"<html>403 blocked url={url} key={TEST_KEY} secret={TEST_SECRET}</html>"
    )
    response = requests.Response()
    response.status_code = 403
    response.reason = "Forbidden"
    response._content = body.encode()
    response.headers["Content-Type"] = "text/html"
    response.url = url
    response.request = requests.Request("GET", url).prepare()

    with pytest.raises(RetriableInvalidCredentialsError) as exc_info:
        stream.validate_response(response)

    message = str(exc_info.value)
    _assert_no_credentials(message)
    assert "consumer_key=[redacted]" in message
    assert "consumer_secret=[redacted]" in message


def test_validate_response_redacts_credentials_from_404_error(stream):
    url = _url_with_query_creds()
    response = requests.Response()
    response.status_code = 404
    response.reason = "Not Found"
    response._content = f"not found at {url}".encode()
    response.headers["Content-Type"] = "text/plain"
    response.url = url
    response.request = requests.Request("GET", url).prepare()

    with pytest.raises(InvalidCredentialsError) as exc_info:
        stream.validate_response(response)

    _assert_no_credentials(str(exc_info.value))


def test_validate_response_redacts_credentials_from_invalid_json_error(stream):
    url = _url_with_query_creds()
    response = requests.Response()
    response.status_code = 200
    response.reason = "OK"
    response._content = f"not-json {TEST_KEY} {TEST_SECRET}".encode()
    response.headers["Content-Type"] = "application/json"
    response.url = url
    response.request = requests.Request("GET", url).prepare()

    with pytest.raises(RetriableAPIError) as exc_info:
        stream.validate_response(response)

    _assert_no_credentials(str(exc_info.value))


def test_request_redacts_credentials_on_connection_error(stream, monkeypatch):
    url = _url_with_query_creds()
    prepared = requests.Request("GET", url).prepare()

    def fail_send(*args, **kwargs):
        raise requests.exceptions.ConnectionError(f"failed for {url}")

    monkeypatch.setattr(stream.requests_session, "send", fail_send)

    with pytest.raises(RetriableAPIError) as exc_info:
        stream._request(prepared, None)

    _assert_no_credentials(str(exc_info.value))