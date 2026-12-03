"""Tests for tap_woocommerce.client."""

import pytest
import requests
from tap_woocommerce.client import WooCommerceStream, RetriableInvalidCredentialsError
from tap_woocommerce.tap import TapWooCommerce


class _ProbeStream(WooCommerceStream):
    name = "coupons"
    path = "coupons"
    primary_keys = ["id"]
    schema = {"type": "object", "properties": {"id": {"type": "integer"}}}


@pytest.fixture
def stream():
    config = {
        "site_url": "https://example.test",
        "consumer_key": "ck_test_key_001",
        "consumer_secret": "cs_test_secret_001",
        "start_date": "2020-01-01T00:00:00.000Z",
    }
    return _ProbeStream(tap=TapWooCommerce(config=config))


def test_validate_response_redacts_credentials_from_403_error(stream):
    url = (
        "https://example.test/wp-json/wc/v3/coupons?"
        "consumer_key=ck_test_key_001&consumer_secret=cs_test_secret_001"
    )
    response = requests.Response()
    response.status_code = 403
    response.reason = "Forbidden"
    response._content = b"<html>403</html>"
    response.headers["Content-Type"] = "text/html"
    response.url = url
    response.request = requests.Request("GET", url).prepare()

    with pytest.raises(RetriableInvalidCredentialsError) as exc_info:
        stream.validate_response(response)

    message = str(exc_info.value)
    assert "ck_test_key_001" not in message
    assert "cs_test_secret_001" not in message
    assert "consumer_key=[redacted]" in message
    assert "consumer_secret=[redacted]" in message