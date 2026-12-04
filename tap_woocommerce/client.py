"""REST client handling, including WooCommerceStream base class."""

import copy
import json
import logging
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, Iterable, Optional

import backoff
import requests
from urllib3.exceptions import ProtocolError
from random_user_agent.user_agent import UserAgent
from random_user_agent.params import SoftwareName, OperatingSystem, Popularity
from hotglue_singer_sdk.authenticators import BasicAuthenticator
from hotglue_singer_sdk.helpers.jsonpath import extract_jsonpath
from hotglue_singer_sdk.streams import RESTStream
from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_etl_exceptions import InvalidCredentialsError
from http.client import RemoteDisconnected
from requests.exceptions import ChunkedEncodingError

logging.getLogger("backoff").setLevel(logging.CRITICAL)

class RetriableInvalidCredentialsError(RetriableAPIError, InvalidCredentialsError):
    pass

class WooCommerceStream(RESTStream):
    """WooCommerce stream class."""

    error_counter = 0

    @property
    def url_base(self) -> str:
        """Return the API URL root, configurable via tap settings."""
        site_url = self.config["site_url"]
        return f"{site_url}/wp-json/wc/v3/"

    def get_wc_version(self):
        if self.config.get("use_old_version"):
            return False
        status_url = f"{self.url_base}system_status"
        headers = self.http_headers
        headers.update(self.authenticator.auth_headers or {})
        try:
            result = self.requests_session.get(url=status_url, headers=headers, timeout=self.timeout)
            result_dict = result.json()
        except:
            return True
        if not result_dict.get("environment"):
            return True
        original_wc_version = result_dict["environment"].get("version")

        if "." in original_wc_version:
            wc_version = ".".join(original_wc_version.split(".")[:2])

        try:
            wc_version = float(wc_version)
        except:
            self.logger.info(f"Non numeric WooCommerce version: {original_wc_version}")
            return True
        
        if wc_version >= 5.6:
            return True
        return False

    records_jsonpath = "$[*]"
    software_names = [SoftwareName.FIREFOX.value]
    operating_systems = [OperatingSystem.WINDOWS.value, OperatingSystem.MAC.value]
    popularity = [Popularity.POPULAR.value]
    user_agents = UserAgent(software_names=software_names, operating_systems=operating_systems, popularity = popularity, limit=100)
    new_version = None

    @property
    def authenticator(self) -> BasicAuthenticator:
        """Return a new authenticator object."""
        return BasicAuthenticator.create_for_stream(
            self,
            username=self.config.get("consumer_key"),
            password=self.config.get("consumer_secret"),
        )

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        # Get the total pages header
        total_pages = response.headers.get("X-WP-TotalPages")
        if response.status_code >= 400:
            if self.error_counter>20:
                return None
            previous_token = previous_token or 1
            total_pages = previous_token + 1
        else:
            self.error_counter = 0

        if total_pages is None:
            return None

        if previous_token is None:
            return 2

        if int(total_pages) > previous_token:
            return previous_token + 1

        return None

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""

        if self.new_version is None:
            self.new_version = self.get_wc_version()

        params: dict = {}
        params["per_page"] = self.config.get("per_page",100)
        params["order"] = "asc"
        params["consumer_key"] = self.config.get("consumer_key"),
        params["consumer_secret"] = self.config.get("consumer_secret"),
        if next_page_token:
            params["page"] = next_page_token
        if self.replication_key:
            self.start_date = self.get_starting_timestamp(context).replace(tzinfo=None)
            if self.new_version:
                params["modified_after"] = self.start_date.isoformat()
            else:
                lookup_days = self.config.get("check_modify_date", 60)
                params["after"] = (self.start_date - timedelta(days=lookup_days)).isoformat()
        return params

    def get_estimated_record_count(self) -> Optional[int]:
        if (self.name == "products" and self.config.get("sync_products", True) is False):
            return 0 

        prepared_request = self.prepare_request(context=None, next_page_token=None)
        if not self.new_version:
            return None
        response = self.request_decorator(self._request)(prepared_request, {})
        
        if self.name in ("store_settings", "shipping_zones"):
            return len(response.json())
        return int(response.headers["X-WP-Total"])

    def _request(
        self, prepared_request: requests.PreparedRequest, context: Optional[dict]
    ) -> requests.Response:

        # Refresh the User-Agent on every request.
        if not self.config.get("user_agent"):
            prepared_request.headers["User-Agent"] = self.user_agents.get_random_user_agent()
        else:
            prepared_request.headers["User-Agent"] = self.config.get("user_agent")
        try:
            response = self.requests_session.send(prepared_request, timeout=self.timeout)
        except requests.exceptions.ConnectionError as exc:
            msg = self._redact_secrets(str(exc)) or f"Connection error for path: {self.path}"
            raise RetriableAPIError(msg) from None
        if self._LOG_REQUEST_METRICS:
            extra_tags = {}
            if self._LOG_REQUEST_METRIC_URLS:
                extra_tags["url"] = prepared_request.path_url
            self._write_request_duration_log(
                endpoint=self.path,
                response=response,
                context=context,
                extra_tags=extra_tags,
            )
        self.validate_response(response)
        logging.debug("Response received successfully.")
        return response

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response and return an iterator of result rows."""
        if response.status_code>=400 and self.config.get("ignore_server_errors"):
            return []
        if self.replication_key and not self.new_version:
            for record in extract_jsonpath(
                self.records_jsonpath, input=response.json()
            ):
                if record.get(self.replication_key) is not None:

                    record_mod_date = datetime.strptime(
                        record[self.replication_key], "%Y-%m-%dT%H:%M:%S"
                    )
                    
                    if record_mod_date > self.start_date:
                        yield record
                else:
                    yield record        
        else:
            yield from extract_jsonpath(self.records_jsonpath, input=response.json())

    @property
    def http_headers(self) -> dict:
        """Return headers dict to be used for HTTP requests."""
        result = self._http_headers
        result["Content-Type"] = "application/json"
        result["User-Agent"] = self.user_agents.get_random_user_agent().strip()
        return result

    def _redact_secrets(self, text: str) -> str:
        """Strip WooCommerce API credentials from log-safe text."""
        secrets = (self.config.get("consumer_key"), self.config.get("consumer_secret"))
        for secret in filter(None, secrets):
            text = text.replace(secret, "[redacted]")
        return text

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response."""
        content_type = response.headers.get("Content-Type", "").lower()
        body = response.text
        if "html" in content_type:
            body = body.replace("\n", " ").replace("\r", " ")
        safe_body = self._redact_secrets(body)

        if response.status_code == 401:
            raise InvalidCredentialsError(
                f"Unauthorized: {response.status_code} {response.reason} at {self.path}"
            )
        if response.status_code >= 400 and self.config.get("ignore_server_errors"):
            self.error_counter += 1
            # NOTE: We return because there's no need for further validation
            return
        elif 500 <= response.status_code < 600 or response.status_code in [429, 403, 104]:
            request_url = self._redact_secrets(response.request.url or "")
            msg = (
                f"{response.status_code} Server Error: "
                f"{response.reason} for path: {self.path} "
                f"Full request url: {request_url} "
                f"Response: {safe_body}"
            )
            raise RetriableInvalidCredentialsError(msg)
        elif 400 <= response.status_code < 500:
            msg = (
                f"{response.status_code} Client Error: "
                f"{response.reason} for path: {self.path} "
                f"Response: {safe_body}"
            )
            raise InvalidCredentialsError(msg)
        try:
            payload = response.json()
        except ValueError:
            raise RetriableAPIError(f"Invalid JSON: {safe_body}")

        if response.status_code != 200 or (
            isinstance(payload, list)
            and all(isinstance(record, dict) and record for record in payload)
        ):
            return

        if (
            isinstance(payload, dict)
            and isinstance(payload.get("code"), str)
            and isinstance(payload.get("message"), str)
            and "data" in payload
        ):
            data = payload["data"]
            status = str(data.get("status", "")) if isinstance(data, dict) else ""
            error_status = int(status) if len(status) == 3 and status.isdecimal() else None
            preview = {
                "code": payload["code"],
                "message": "[redacted]",
                "data": {"status": error_status} if error_status is not None else "[redacted]",
            }
        else:
            preview = {
                "type": type(payload).__name__,
                "expected": "a list of non-empty objects",
            }

        body = json.dumps(preview)
        secrets = (self.config.get("consumer_key"), self.config.get("consumer_secret"))
        for secret in filter(None, secrets):
            body = body.replace(json.dumps(secret)[1:-1], "[redacted]")
        msg = f"Received 200 response with unexpected body:\n{body[:500]}\nEndpoint: {self.path}"
        self.logger.warning("%s", msg)
        raise FatalAPIError(msg)

    def request_decorator(self, func: Callable) -> Callable:
        """Instantiate a decorator for handling request failures."""
        decorator: Callable = backoff.on_exception(
            backoff.expo,
            (
                RetriableAPIError,
                requests.exceptions.ReadTimeout,
                requests.exceptions.ConnectionError,
                ProtocolError,
                RemoteDisconnected,
                ChunkedEncodingError
            ),
            max_tries=10,
            factor=4,
            on_backoff=self.backoff_handler,
        )(func)
        return decorator

    def _sync_children(self, child_context: dict) -> None:
        for child_stream in self.child_streams:
            if child_stream.selected or child_stream.has_selected_descendents:
                if child_context:
                    child_stream.sync(context=child_context)

    def process_meta_data(self, row: dict) -> dict:
        new_row = copy.deepcopy(row)
        for key, value in row.items():
            if key == "meta_data":
                for index, meta_data in enumerate(value):
                    if not meta_data or isinstance(meta_data["value"], str):
                        continue
                    elif meta_data["value"] is not None:
                        try:
                            new_row[key][index]["value"] = json.dumps(meta_data["value"])
                        except:
                            new_row[key][index]["value"] = str(meta_data["value"])
                    elif meta_data["value"] is None:
                        new_row[meta_data["key"]] = ""
            elif isinstance(value, list) and value:
                new_list = []
                for item in value:
                    if isinstance(item, dict):
                        new_list.append(self.process_meta_data(item))
                    else:
                        new_list.append(item)
                new_row[key] = new_list
            elif isinstance(value, dict) and any(isinstance(v, dict) for v in value.values()):
                new_row[key] = self.process_meta_data(value)
        return copy.deepcopy(new_row)

    def post_process(self, row: dict, context: Optional[dict] = None) -> Optional[dict]:
        if row.get(self.replication_key) is None:
            if row.get("date_created"):
                row[self.replication_key] = row["date_created"]
            else:
                row[self.replication_key] = datetime(1970,1,1)
                
        if "parent_id" in row:
            try:
                row['parent_id'] = int(row['parent_id'])
            except:
                row['parent_id'] = 0

        if "price" in row:
            if isinstance(row['price'],bool):
                row['price'] = str(row['price'])
                
        return self.process_meta_data(row)

    @property
    def timeout(self) -> int:
        """Return the request timeout limit in seconds.

        The default timeout is 300 seconds, or as defined by DEFAULT_REQUEST_TIMEOUT.

        Returns:
            The request timeout limit as number of seconds.
        """
        return 500

    def backoff_handler(self, details) -> None:
        """Adds additional behaviour prior to retry.

        By default will log out backoff details, developers can override
        to extend or change this behaviour.

        Args:
            details: backoff invocation details
                https://github.com/litl/backoff#event-handlers
        """
        logging.info(
            "Backing off {wait:0.1f} seconds after {tries} tries "
            "calling function {target} with args {args} and kwargs "
            "{kwargs}".format(**details)
        )

    def get_records(self, context: Optional[dict]):
        sync_products = self.config.get("sync_products", True)
        if self.name == "products" and sync_products == False:
            pass
        else:
            for record in self.request_records(context):
                transformed_record = self.post_process(record, context)
                if transformed_record is None:
                    continue

                missing_keys = [
                    key for key in self.primary_keys
                    if transformed_record.get(key) is None
                ]
                if missing_keys:
                    msg = (
                        f"Missing primary key(s) {', '.join(missing_keys)} "
                        f"in record from {self.path}"
                    )
                    self.logger.warning("%s", msg)
                    raise FatalAPIError(msg)

                yield transformed_record
