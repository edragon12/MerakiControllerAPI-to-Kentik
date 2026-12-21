import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from urllib.error import HTTPError

from collector import (
    CollectorError,
    as_float,
    as_int,
    build_collector_health_line,
    build_metrics,
    collect_once,
    escape_tag,
    field_value,
    fetch_meraki,
    format_last_connected,
    http_json_page,
    latest_history,
    line,
    load_config,
    load_dotenv_file,
    mock_payloads,
    normalize_tag_value,
    parse_last_seen,
    sanitize_organization_id,
    send_to_kentik,
)


class FakeResponse:
    def __init__(self, payload, headers=None, status=200):
        self.payload = payload
        self.headers = headers or {}
        self.status = status

    def read(self):
        import json
        return json.dumps(self.payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False


class CollectorTests(unittest.TestCase):
    def test_mock_metrics_include_dashboard_measurements(self):
        metrics = build_metrics(mock_payloads(), "org-123", 1700000000000000000)
        self.assertEqual(len(metrics), 8)
        self.assertTrue(any(x.startswith("meraki_device_status,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_uplink_quality,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_uplink_status,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_wireless_connection,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_wireless_client,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_wireless_access_point,") for x in metrics))
        self.assertTrue(any(x.startswith("meraki_wireless_ap,") for x in metrics))
        ap = next(x for x in metrics if x.startswith("meraki_wireless_access_point,"))
        self.assertIn("ap_ip=10.0.0.2", ap)
        self.assertIn("ap_mac=aa:bb:cc:dd:ee:02", ap)
        self.assertIn("bssid=aa:bb:cc:dd:ee:03", ap)
        self.assertIn("ssid=Corp-WiFi", ap)
        self.assertIn("radio_type=5", ap)
        self.assertIn("channel=36i", ap)
        self.assertIn("current_endpoint_count=7i", ap)
        self.assertIn("bandwidth_utilization_kbps=2450.0", ap)
        self.assertIn("channel_utilization_percent=42.5", ap)
        wireless = next(x for x in metrics if x.startswith("meraki_wireless_client,"))
        self.assertIn("client_name=Lab\\ Laptop", wireless)
        self.assertIn("connected=true", wireless)
        self.assertIn("data_rate_kbps=12000.0", wireless)
        self.assertIn("data_rate_bps=12000000.0", wireless)
        self.assertIn("throughput_kbps=12000.0", wireless)
        self.assertIn("signal_strength_dbm=-58.0", wireless)
        self.assertIn("connected_at=\"2026-10-14T12:00:00Z\"", wireless)
        self.assertIn("last_connected=10/14/2026\\ 12:00\\ PM\\ UTC", wireless)
        self.assertNotIn("last_connected=\"", wireless)
        self.assertIn("transmitted_mb=120.5625", wireless)
        self.assertIn("loss_percent=0.5", "\n".join(metrics))
        self.assertIn("latency_ms=23.4", "\n".join(metrics))

    def test_last_connected_matches_dashboard_style_utc_format(self):
        self.assertEqual(format_last_connected(1791979200), "10/14/2026 12:00:00 PM UTC")
        self.assertEqual(format_last_connected(1791992312), "10/14/2026 3:38:32 PM UTC")
        self.assertEqual(format_last_connected(1791992312, 3600), "10/14/2026 3:00 PM UTC")
        self.assertEqual(format_last_connected(1791992312, 86400), "10/14/2026 12:00 AM UTC")

    def test_parse_last_seen_accepts_epoch_string_and_iso(self):
        self.assertEqual(parse_last_seen(1791979200), 1791979200.0)
        self.assertEqual(parse_last_seen("1791979200"), 1791979200.0)
        self.assertEqual(parse_last_seen(1791979200000), 1791979200.0)
        self.assertEqual(parse_last_seen("2026-10-14T12:00:00Z"), 1791979200.0)
        self.assertIsNone(parse_last_seen(None))
        self.assertIsNone(parse_last_seen("not a date"))

    def test_missing_last_seen_is_unknown(self):
        payloads = mock_payloads()
        for clients in payloads["wireless_clients"].values():
            for client in clients:
                client.pop("lastSeen", None)
        metrics = build_metrics(payloads, "org-123", 1700000000000000000)
        wireless = next(x for x in metrics if x.startswith("meraki_wireless_client,"))
        self.assertIn("last_connected=unknown", wireless)
        self.assertTrue(wireless.endswith(" 1700000000000000000"))

    def test_escaping(self):
        self.assertEqual(escape_tag("a b,c=d"), "a\\ b\\,c\\=d")
        self.assertEqual(field_value('a"b'), '"a\\"b"')

    def test_integer_and_float_fields(self):
        result = line("m", {"host": "x"}, {"count": 2, "ratio": 1.5})
        self.assertIn("count=2i", result)
        self.assertIn("ratio=1.5", result)

    def test_client_timespan_defaults_to_one_day_and_is_configurable(self):
        default_config = load_config({})
        self.assertEqual(default_config.client_timespan_seconds, 86400)
        custom_config = load_config({"MERAKI_CLIENT_TIMESPAN": "3600"})
        self.assertEqual(custom_config.client_timespan_seconds, 3600)

    def test_meraki_fetch_follows_link_header_pagination(self):
        config = load_config({
            "MERAKI_API_KEY": "key",
            "MERAKI_ORG_ID": "org",
            "HTTP_MAX_RETRIES": "0",
        })
        pages = [
            FakeResponse([{"id": "one"}], {"Link": '<https://api.meraki.com/api/v1/next?page=2>; rel="next"'}),
            FakeResponse([{"id": "two"}]),
        ]
        requested_urls = []

        def opener(request, timeout):
            requested_urls.append(request.full_url)
            return pages.pop(0)

        result = fetch_meraki(config, "/organizations/org/devices", opener=opener)
        self.assertEqual(result, [{"id": "one"}, {"id": "two"}])
        self.assertEqual(len(requested_urls), 2)
        self.assertIn("page=2", requested_urls[1])

    def test_http_json_retries_rate_limit_and_honors_retry_after(self):
        attempts = []
        sleeps = []
        failure = HTTPError(
            "https://api.meraki.com/test",
            429,
            "Too Many Requests",
            {"Retry-After": "0"},
            io.BytesIO(b"rate limited"),
        )

        def opener(request, timeout):
            attempts.append(request.full_url)
            if len(attempts) == 1:
                raise failure
            return FakeResponse({"ok": True})

        payload, _ = http_json_page(
            "https://api.meraki.com/test",
            {},
            5,
            opener=opener,
            sleeper=sleeps.append,
            max_retries=2,
            backoff_seconds=0.0,
        )
        self.assertEqual(payload, {"ok": True})
        self.assertEqual(len(attempts), 2)
        self.assertEqual(sleeps, [0.0])

    def test_kentik_ingest_retries_transient_status(self):
        config = load_config({
            "KENTIK_INGEST_URL": "https://kentik.example/write",
            "KENTIK_EMAIL": "user@example.com",
            "KENTIK_API_TOKEN": "token",
            "HTTP_MAX_RETRIES": "1",
            "HTTP_RETRY_BACKOFF_SECONDS": "0",
        })
        responses = [
            FakeResponse({}, {"Retry-After": "0"}, status=503),
            FakeResponse({}, status=204),
        ]
        sleeps = []

        def post(request, timeout):
            return responses.pop(0)

        send_to_kentik(config, "measurement value=1i\n", post=post, sleeper=sleeps.append)
        self.assertEqual(len(sleeps), 1)
        self.assertEqual(sleeps, [0.0])

    def test_meraki_fetch_stops_at_configured_page_limit(self):
        config = load_config({
            "MERAKI_API_KEY": "key",
            "MERAKI_ORG_ID": "org",
            "MERAKI_MAX_PAGES": "2",
            "HTTP_MAX_RETRIES": "0",
        })
        pages = [
            FakeResponse([{"id": "one"}], {"Link": '<https://api.meraki.com/page=2>; rel="next"'}),
            FakeResponse([{"id": "two"}], {"Link": '<https://api.meraki.com/page=3>; rel="next"'}),
        ]

        def opener(request, timeout):
            return pages.pop(0)

        with self.assertRaises(CollectorError):
            fetch_meraki(config, "/organizations/org/devices", opener=opener)

    def test_dotenv_loader_does_not_override_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            dotenv = os.path.join(directory, ".env")
            with open(dotenv, "w", encoding="utf-8") as handle:
                handle.write("TEST_MERAKI_KEY=example\n")
            old = os.environ.pop("TEST_MERAKI_KEY", None)
            try:
                load_dotenv_file(dotenv)
                self.assertEqual(os.environ["TEST_MERAKI_KEY"], "example")
            finally:
                os.environ.pop("TEST_MERAKI_KEY", None)
                if old is not None:
                    os.environ["TEST_MERAKI_KEY"] = old

    def test_empty_and_none_tags_normalize_to_unknown(self):
        self.assertEqual(normalize_tag_value(None), "unknown")
        self.assertEqual(normalize_tag_value(""), "unknown")
        self.assertEqual(normalize_tag_value("   "), "unknown")
        result = line("m", {"device_name": "", "model": None, "network_id": "N_123456"}, {"online": True})
        self.assertIn("device_name=unknown", result)
        self.assertIn("model=unknown", result)
        self.assertNotIn("device_name=, ", result)
        self.assertNotIn("=None", result)
        self.assertNotIn("model=,", result)

        payloads = mock_payloads()
        payloads["devices"][0]["name"] = ""
        payloads["devices"][0]["model"] = None
        payloads["devices"][0]["networkId"] = None
        payloads["devices"][1]["name"] = None
        payloads["wireless_ap_statuses"]["items"][0]["name"] = ""
        metrics = build_metrics(payloads, "org-123", 1700000000000000000)
        joined = "\n".join(metrics)
        self.assertNotIn("device_name=,", joined)
        self.assertNotIn("device_name=None", joined)
        self.assertNotIn("model=None", joined)
        self.assertNotIn("model=,", joined)
        self.assertNotIn("network_id=None", joined)
        status = next(x for x in metrics if x.startswith("meraki_device_status,") and "Q2XX-TEST-001" in x)
        self.assertIn("device_name=unknown", status)
        self.assertIn("model=unknown", status)
        self.assertIn("network_id=unknown", status)

    def test_wireless_client_uses_poll_timestamp_and_keeps_last_seen_metadata(self):
        poll_ts = 1700000000000000000
        last_seen_ns = 1791979200 * 1_000_000_000
        metrics = build_metrics(mock_payloads(), "org-123", poll_ts)
        wireless = next(x for x in metrics if x.startswith("meraki_wireless_client,"))
        self.assertTrue(wireless.endswith(f" {poll_ts}"))
        self.assertFalse(wireless.endswith(f" {last_seen_ns}"))
        self.assertIn('connected_at="2026-10-14T12:00:00Z"', wireless)
        self.assertIn("last_connected=10/14/2026\\ 12:00\\ PM\\ UTC", wireless)

    def test_latest_history_walks_back_past_null_trailing_sample(self):
        self.assertEqual(
            latest_history([
                {"startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z", "clientCount": 7},
                {"startTs": "2026-10-14T12:05:00Z", "endTs": "2026-10-14T12:10:00Z", "clientCount": None},
            ])["clientCount"],
            7,
        )
        payloads = mock_payloads()
        payloads["wireless_client_counts"]["Q2XX-TEST-002"] = [
            {"startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z", "clientCount": 7},
            {"startTs": "2026-10-14T12:05:00Z", "endTs": "2026-10-14T12:10:00Z", "clientCount": None},
        ]
        payloads["wireless_usage"]["Q2XX-TEST-002|5"] = [
            {"startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z",
             "totalKbps": 2450, "sentKbps": 650, "receivedKbps": 1800},
            {"startTs": "2026-10-14T12:05:00Z", "endTs": "2026-10-14T12:10:00Z",
             "totalKbps": None, "sentKbps": None, "receivedKbps": None},
        ]
        metrics = build_metrics(payloads, "org-123", 1700000000000000000)
        ap = next(x for x in metrics if x.startswith("meraki_wireless_access_point,"))
        self.assertIn("current_endpoint_count=7i", ap)
        self.assertIn("bandwidth_utilization_kbps=2450.0", ap)
        self.assertNotIn("current_endpoint_count=0i", ap)

    def test_endpoint_count_is_emitted_once_per_ap_and_repeated_on_radio_rows(self):
        payloads = mock_payloads()
        payloads["wireless_ap_statuses"]["items"][0]["basicServiceSets"].append({
            "bssid": "aa:bb:cc:dd:ee:04",
            "ssid": {"name": "Corp-WiFi", "number": 0, "enabled": True, "advertised": True},
            "radio": {"band": "2.4", "channel": 6, "channelWidth": 20, "power": 12, "isBroadcasting": True, "index": "0"},
        })
        payloads["wireless_usage"]["Q2XX-TEST-002|2.4"] = [{
            "startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z",
            "totalKbps": 100, "sentKbps": 40, "receivedKbps": 60,
        }]
        payloads["wireless_channel_utilization"][0]["byBand"].append({
            "band": "2.4", "total": {"percentage": 11.0}, "wifi": {"percentage": 8.0}, "nonWifi": {"percentage": 3.0},
        })
        metrics = build_metrics(payloads, "org-123", 1700000000000000000)
        radio_rows = [x for x in metrics if x.startswith("meraki_wireless_access_point,")]
        ap_rows = [x for x in metrics if x.startswith("meraki_wireless_ap,")]
        self.assertEqual(len(radio_rows), 2)
        self.assertEqual(len(ap_rows), 1)
        self.assertTrue(all("current_endpoint_count=7i" in row for row in radio_rows))
        self.assertIn("current_endpoint_count=7i", ap_rows[0])
        self.assertNotIn("radio_type=", ap_rows[0])
        self.assertNotIn("ssid=", ap_rows[0])

    def test_null_numeric_api_fields_do_not_raise(self):
        self.assertEqual(as_float(None), 0.0)
        self.assertEqual(as_int(None), 0)
        payloads = mock_payloads()
        payloads["uplink_quality"][0]["timeSeries"] = [
            {"ts": "2026-10-14T12:00:00Z", "lossPercent": 0.5, "latencyMs": 23.4},
            {"ts": "2026-10-14T12:05:00Z", "lossPercent": None, "latencyMs": None},
        ]
        payloads["wireless_connection"]["N-test-01"] = {
            "assoc": None, "auth": None, "dhcp": None, "dns": None, "success": None,
        }
        metrics = build_metrics(payloads, "org-123", 1700000000000000000)
        joined = "\n".join(metrics)
        self.assertIn("loss_percent=0.5", joined)
        self.assertIn("latency_ms=23.4", joined)
        connection = next(x for x in metrics if x.startswith("meraki_wireless_connection,"))
        self.assertIn("assoc_failures=0i", connection)
        self.assertIn("auth_failures=0i", connection)
        self.assertIn("dhcp_failures=0i", connection)
        self.assertIn("dns_failures=0i", connection)
        self.assertIn("success=0i", connection)

    def test_max_wireless_access_points_is_respected(self):
        payloads = mock_payloads()
        payloads["wireless_ap_statuses"]["items"].append({
            "serial": "Q2XX-TEST-003", "name": "mr-test-02",
            "network": {"id": "N-test-01", "name": "Test Network"},
            "basicServiceSets": [{
                "bssid": "aa:bb:cc:dd:ee:05",
                "ssid": {"name": "Corp-WiFi", "number": 0, "enabled": True, "advertised": True},
                "radio": {"band": "5", "channel": 44, "channelWidth": 80, "power": 18, "isBroadcasting": True, "index": "1"},
            }],
        })
        metrics = build_metrics(payloads, "org-123", 1700000000000000000, max_wireless_access_points=1)
        serials = {
            part.split("=", 1)[1]
            for row in metrics if row.startswith("meraki_wireless_ap,")
            for part in row.split()[0].split(",")
            if part.startswith("device_serial=")
        }
        self.assertEqual(serials, {"Q2XX-TEST-002"})
        self.assertFalse(any("Q2XX-TEST-003" in row for row in metrics if "meraki_wireless_ap" in row or "meraki_wireless_access_point" in row))

    def test_single_org_id_and_comma_separated_org_ids(self):
        single = load_config({"MERAKI_ORG_ID": "org-123"})
        self.assertEqual(single.org_id, "org-123")
        self.assertEqual(single.org_ids, ["org-123"])
        multi = load_config({"MERAKI_ORG_IDS": "org-123, org-456", "MERAKI_ORG_ID": "org-ignored"})
        self.assertEqual(multi.org_id, "org-123")
        self.assertEqual(multi.org_ids, ["org-123", "org-456"])

    def test_channel_utilization_query_uses_interval_and_multi_org_collects_each_org(self):
        config = load_config({
            "MERAKI_API_KEY": "key",
            "MERAKI_ORG_IDS": "org-123,org-456",
            "MAX_WIRELESS_ACCESS_POINTS": "1",
            "MAX_WIRELESS_CLIENTS": "0",
        })
        calls = []

        def fake_fetch(cfg, path, query=None, getter=None, **kwargs):
            calls.append((cfg.org_id, path, query))
            if path.endswith("/devices") and "/wireless/" not in path:
                return [{
                    "serial": "Q2XX-TEST-002", "name": "mr-test-01", "model": "MR46",
                    "networkId": "N_123456", "productType": "wireless",
                    "mac": "aa:bb:cc:dd:ee:02", "lanIp": "192.0.2.20",
                }]
            if path.endswith("/devices/statuses"):
                return [{"serial": "Q2XX-TEST-002", "status": "online", "lanIp": "192.0.2.20"}]
            if path.endswith("/wireless/ssids/statuses/byDevice"):
                return {"items": [{
                    "serial": "Q2XX-TEST-002", "name": "mr-test-01",
                    "network": {"id": "N_123456", "name": "Test Network"},
                    "basicServiceSets": [{
                        "bssid": "aa:bb:cc:dd:ee:03",
                        "ssid": {"name": "Corp-WiFi", "number": 0},
                        "radio": {"band": "5", "channel": 36, "channelWidth": 80},
                    }],
                }]}
            if "channelUtilization/history/byDevice/byInterval" in path:
                return [{
                    "serial": "Q2XX-TEST-002",
                    "startTs": "2026-10-14T12:00:00Z",
                    "endTs": "2026-10-14T12:05:00Z",
                    "byBand": [{"band": "5", "total": {"percentage": 42.5}, "wifi": {"percentage": 35.0}, "nonWifi": {"percentage": 7.5}}],
                }]
            if path.endswith("/clientCountHistory"):
                return [{"startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z", "clientCount": 7}]
            if path.endswith("/usageHistory"):
                return [{"startTs": "2026-10-14T12:00:00Z", "endTs": "2026-10-14T12:05:00Z",
                         "totalKbps": 2450, "sentKbps": 650, "receivedKbps": 1800}]
            if path.endswith("/clients"):
                return []
            if path.endswith("/connectionStats"):
                return {"assoc": 0, "auth": 0, "dhcp": 0, "dns": 0, "success": 1}
            return []

        import collector as collector_module
        original = collector_module.fetch_meraki
        collector_module.fetch_meraki = fake_fetch
        try:
            with redirect_stdout(io.StringIO()):
                metrics = collect_once(config, "real", dry_run=True)
        finally:
            collector_module.fetch_meraki = original

        channel_calls = [query for _, path, query in calls if "channelUtilization/history/byDevice/byInterval" in path]
        self.assertEqual(len(channel_calls), 2)
        for query in channel_calls:
            self.assertEqual(query.get("interval"), 300)
            self.assertNotIn("resolution", query)
        org_ids = {org_id for org_id, _, _ in calls}
        self.assertEqual(org_ids, {"org-123", "org-456"})
        self.assertTrue(any("organization_id=org-123" in row for row in metrics))
        self.assertTrue(any("organization_id=org-456" in row for row in metrics))
        self.assertTrue(any(row.startswith("meraki_wireless_ap,") for row in metrics))

    def test_device_status_includes_last_poll_epoch(self):
        poll_ts = 1700000000000000000
        metrics = build_metrics(mock_payloads(), "org-123", poll_ts)
        status_rows = [row for row in metrics if row.startswith("meraki_device_status,")]
        self.assertEqual(len(status_rows), 2)
        for row in status_rows:
            self.assertIn("last_poll_epoch=1700000000i", row)
            self.assertTrue(row.endswith(f" {poll_ts}"))

        metrics = build_metrics(mock_payloads(), "org-123", poll_ts, last_poll_epoch=1700000123)
        status = next(row for row in metrics if row.startswith("meraki_device_status,"))
        self.assertIn("last_poll_epoch=1700000123i", status)

    def test_sanitize_organization_id_is_comma_free(self):
        self.assertEqual(sanitize_organization_id("org-123"), "org-123")
        self.assertEqual(sanitize_organization_id("org,123"), "org123")
        self.assertEqual(sanitize_organization_id(""), "mock-org")
        self.assertEqual(sanitize_organization_id(None), "mock-org")
        self.assertEqual(sanitize_organization_id(",,,"), "mock-org")

    def test_collector_health_line_protocol(self):
        poll_ts = 1700000000000000000
        health = build_collector_health_line(
            "org,123",
            last_poll_epoch=1700000123,
            poll_duration_ms=42,
            metric_lines_sent=9,
            timestamp_ns=poll_ts,
            collector_host="collector host,1",
        )
        self.assertTrue(health.startswith("meraki_collector_health,"))
        self.assertIn("organization_id=org123", health)
        self.assertNotIn("organization_id=org,123", health)
        self.assertIn("collector_host=collector\\ host\\,1", health)
        self.assertIn("last_poll_epoch=1700000123i", health)
        self.assertIn("poll_duration_ms=42i", health)
        self.assertIn("metric_lines_sent=9i", health)
        self.assertIn("poll_success=1i", health)
        self.assertTrue(health.endswith(f" {poll_ts}"))

    def test_collect_once_emits_collector_health_and_last_poll_epoch(self):
        config = load_config({"MERAKI_ORG_ID": "org-123"})
        with redirect_stdout(io.StringIO()):
            metrics = collect_once(config, "mock", dry_run=True)

        health_rows = [row for row in metrics if row.startswith("meraki_collector_health,")]
        self.assertEqual(len(health_rows), 1)
        health = health_rows[0]
        self.assertIn("organization_id=org-123", health)
        self.assertIn("collector_host=", health)
        self.assertNotIn("collector_host=,", health)
        self.assertIn("poll_success=1i", health)
        self.assertIn(f"metric_lines_sent={len(metrics)}i", health)
        self.assertRegex(health, r"last_poll_epoch=\d+i")
        self.assertRegex(health, r"poll_duration_ms=\d+i")

        poll_ts = health.rsplit(" ", 1)[1]
        self.assertTrue(poll_ts.isdigit())
        self.assertGreaterEqual(len(poll_ts), 19)
        last_poll_epoch = next(
            part.split("=", 1)[1]
            for part in health.split()[1].split(",")
            if part.startswith("last_poll_epoch=")
        )
        duration = next(
            part.split("=", 1)[1]
            for part in health.split()[1].split(",")
            if part.startswith("poll_duration_ms=")
        )
        self.assertTrue(last_poll_epoch.endswith("i"))
        self.assertTrue(duration.endswith("i"))
        self.assertGreaterEqual(int(duration[:-1]), 0)

        status_rows = [row for row in metrics if row.startswith("meraki_device_status,")]
        self.assertTrue(status_rows)
        for row in status_rows:
            self.assertIn(f"last_poll_epoch={last_poll_epoch}", row)
            self.assertTrue(row.endswith(f" {poll_ts}"))
        self.assertTrue(health.endswith(f" {poll_ts}"))

    def test_collect_once_emits_one_health_line_per_org_with_comma_free_ids(self):
        config = load_config({
            "MERAKI_API_KEY": "key",
            "MERAKI_ORG_IDS": "org-123,org-456",
            "MAX_WIRELESS_ACCESS_POINTS": "1",
            "MAX_WIRELESS_CLIENTS": "0",
        })

        def fake_fetch(cfg, path, query=None, getter=None, **kwargs):
            if path.endswith("/devices") and "/wireless/" not in path:
                return [{
                    "serial": "Q2XX-TEST-002", "name": "mr-test-01", "model": "MR46",
                    "networkId": "N_123456", "productType": "wireless",
                    "mac": "aa:bb:cc:dd:ee:02", "lanIp": "192.0.2.20",
                }]
            if path.endswith("/devices/statuses"):
                return [{"serial": "Q2XX-TEST-002", "status": "online", "lanIp": "192.0.2.20"}]
            if path.endswith("/wireless/ssids/statuses/byDevice"):
                return {"items": []}
            return []

        import collector as collector_module
        original = collector_module.fetch_meraki
        collector_module.fetch_meraki = fake_fetch
        try:
            with redirect_stdout(io.StringIO()):
                metrics = collect_once(config, "real", dry_run=True)
        finally:
            collector_module.fetch_meraki = original

        health_rows = [row for row in metrics if row.startswith("meraki_collector_health,")]
        self.assertEqual(len(health_rows), 2)
        health_orgs = set()
        for row in health_rows:
            self.assertIn(f"metric_lines_sent={len(metrics)}i", row)
            self.assertIn("poll_success=1i", row)
            org_tag = next(
                part.split("=", 1)[1]
                for part in row.split()[0].split(",")
                if part.startswith("organization_id=")
            )
            self.assertNotIn(",", org_tag)
            health_orgs.add(org_tag)
        self.assertEqual(health_orgs, {"org-123", "org-456"})
        status_rows = [row for row in metrics if row.startswith("meraki_device_status,")]
        self.assertEqual(len(status_rows), 2)
        for row in status_rows:
            self.assertRegex(row, r"last_poll_epoch=\d+i")


if __name__ == "__main__":
    unittest.main()
