"""تست‌های موتور sms_tool."""

import contextlib
import io
import json
import unittest
from pathlib import Path

from aiohttp import web

import sms_tool as st
import sms_bomber as sb


class CanonicalTests(unittest.TestCase):
    def test_accepts_every_common_form(self):
        for raw in [
            "+989123456789",
            "989123456789",
            "00989123456789",
            "09123456789",
            "9123456789",
            "+98 912 345 6789",
            " 0912-345-6789 ",
        ]:
            with self.subTest(raw=raw):
                self.assertEqual(st.canonical(raw), "+989123456789")

    def test_keeps_nine_and_eight_after_country_code(self):
        # lstrip("+98") روی مجموعه کاراکتر کار می‌کند، نه پیشوند رشته
        self.assertEqual(st.canonical("+989891234567"), "+989891234567")
        self.assertEqual(st._local("+989891234567"), "09891234567")
        self.assertEqual(st._cc("+989891234567"), "9891234567")

    def test_rejects_garbage(self):
        for raw in ["", "12", "0912345678", "+9891234567", "abc", "+15551234567"]:
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    st.canonical(raw)


class BuildRequestTests(unittest.TestCase):
    def test_query_params_are_url_encoded(self):
        p = st.Provider("t", "https://example.test/x", method="GET",
                        params_fn=lambda ph, c: {"mobile": st._intl(ph)})
        req = st.build_request(p, "+989123456789")
        self.assertIn("mobile=%2B989123456789", req["url"])

    def test_json_payload(self):
        p = st.Provider("t", "https://example.test/x",
                        payload_fn=lambda ph, c: {"mobile": st._local(ph)})
        req = st.build_request(p, "09123456789")
        self.assertEqual(req["kwargs"]["json"], {"mobile": "09123456789"})
        self.assertNotIn("data", req["kwargs"])

    def test_form_payload(self):
        p = st.Provider("t", "https://example.test/x", body="form",
                        payload_fn=lambda ph, c: {"mobile": st._local(ph)})
        req = st.build_request(p, "09123456789")
        self.assertEqual(req["kwargs"]["data"], {"mobile": "09123456789"})

    def test_get_has_no_body(self):
        p = st.Provider("t", "https://example.test/x", method="GET",
                        payload_fn=lambda ph, c: {"mobile": st._local(ph)})
        req = st.build_request(p, "09123456789")
        self.assertEqual(req["kwargs"], {})

    def test_all_number_formats_come_from_one_input(self):
        p = st.Provider("t", "x", template={
            "url": "https://example.test/?intl={intl}&local={local}&cc={cc}&nop={nop}&z={00}",
        })
        req = st.build_request(p, "+989123456789")
        url = req["url"]
        for part in ("intl=%2B989123456789", "local=09123456789", "cc=9123456789",
                     "nop=989123456789", "z=00989123456789"):
            self.assertIn(part, url)

    def test_user_agents_are_firefox(self):
        self.assertGreaterEqual(len(st.USER_AGENTS), 10)
        for ua in st.USER_AGENTS:
            self.assertIn("Firefox/", ua)
            self.assertNotIn("Chrome/", ua)
        p = st.Provider("t", "https://example.test/x")
        req = st.build_request(p, "09123456789")
        self.assertIn(req["headers"]["User-Agent"], st.USER_AGENTS)


class ErrorDetectionTests(unittest.TestCase):
    def test_http_200_with_error_body_is_a_failure(self):
        self.assertIsNotNone(st._default_error(200, {"error": "too many"}))

    def test_success_false_is_a_failure(self):
        self.assertIsNotNone(st._default_error(200, {"success": False}))

    def test_clean_body_passes(self):
        self.assertIsNone(st._default_error(200, {"status": "ok"}))

    def test_http_500_is_a_failure(self):
        self.assertIsNotNone(st._default_error(500, ""))


class EngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = []
        self.status = 200
        self.body = {"ok": True}

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", self._handler)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        self.base = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self._runner.cleanup()

    async def _handler(self, request):
        body = await request.text()
        self.calls.append((request.method, request.path_qs, body))
        if self.status >= 400:
            return web.Response(status=self.status, text=json.dumps(self.body))
        return web.json_response(self.body, status=self.status)

    def _provider(self):
        return st.Provider("t", f"{self.base}/p")

    async def test_success(self):
        p = self._provider()
        async with st.SmsEngine([p]) as eng:
            res = await eng.fire(p, "+989123456789")
        self.assertTrue(res.ok)
        self.assertEqual(res.status, 200)

    async def test_200_with_error_body_is_reported_as_failure(self):
        self.body = {"error": "rate limited"}
        p = self._provider()
        async with st.SmsEngine([p]) as eng:
            res = await eng.fire(p, "+989123456789")
        self.assertFalse(res.ok)
        self.assertIn("error", res.error or "")

    async def test_4xx_is_not_retried(self):
        self.status = 400
        self.body = {"error": "bad"}
        p = self._provider()
        async with st.SmsEngine([p]) as eng:
            res = await eng.fire(p, "+989123456789")
        self.assertFalse(res.ok)
        self.assertEqual(len(self.calls), 1)

    async def test_5xx_is_retried_once(self):
        self.status = 500
        self.body = {"error": "boom"}
        p = self._provider()
        async with st.SmsEngine([p]) as eng:
            res = await eng.fire(p, "+989123456789")
        self.assertFalse(res.ok)
        self.assertEqual(len(self.calls), 2)

    async def test_circuit_breaker_skips_dead_provider(self):
        self.status = 400
        self.body = {"error": "bad"}
        p = self._provider()
        async with st.SmsEngine([p]) as eng:
            for _ in range(4):
                await eng.fire(p, "+989123456789")
            self.assertEqual(len(self.calls), 4)
            res = await eng.fire(p, "+989123456789")
        self.assertTrue(res.skipped)
        self.assertEqual(len(self.calls), 4)

    async def test_burst_copies_are_sent_together(self):
        p = self._provider()
        p.copies = 3
        async with st.SmsEngine([p]) as eng:
            res = await eng.fire(p, "+989123456789")
        self.assertTrue(res.ok)
        self.assertEqual(res.repeats, 3)
        self.assertEqual(len(self.calls), 3)


class ApiFileTests(unittest.TestCase):
    def test_every_entry_builds_a_request_and_calls_exist(self):
        path = Path(st.__file__).with_name("apis.json")
        providers = st.load_api_file(path)
        self.assertGreater(len(providers), 250)
        calls = {p.key for p in providers if p.kind == "call"}
        for k in ("digikala_call", "digikalajet_call", "alibaba_call", "namava_call",
                  "snapp_call", "trip_call", "tapsi_call", "tapsi_drivers_call",
                  "tap30_call", "paklean_call", "novibook_call", "azki_call",
                  "ragham_call", "mrbilit_call", "gap_call"):
            self.assertIn(k, calls)
        for p in providers:
            req = st.build_request(p, "+989123456789")
            self.assertTrue(req["url"].startswith("http"), p.key)
            self.assertNotIn("{local}", req["url"])
            self.assertNotIn("{cc}", req["url"])
            self.assertNotIn("{nop}", req["url"])
            self.assertNotIn("{00}", req["url"])


class WaveTests(unittest.TestCase):
    def test_holdoff_skips_recent_success(self):
        p = st.Provider("t", "https://example.test/x")
        phone = "+989123456789"
        last = {f"{phone}|t": 1000.0}
        self.assertEqual(len(st.wave_items([phone], [p], last, 120.0, 1050.0)), 0)
        self.assertEqual(len(st.wave_items([phone], [p], last, 120.0, 1120.0)), 1)
        self.assertEqual(len(st.wave_items([phone], [p], {}, 120.0, 1050.0)), 1)


class PhoneInputTests(unittest.TestCase):
    def test_phone_argument_works_in_dry_run(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = st.main(["--phone", "09123456789", "--burst", "3", "--dry-run",
                          "--apis", "no-such-apis.json"])
        self.assertEqual(rc, 0)
        self.assertIn("+989123456789", out.getvalue())

    def test_builtin_call_providers_are_configured(self):
        self.assertGreaterEqual(len(st.CALL_PROVIDERS_IR), 12)
        self.assertTrue(all(p.configured and p.kind == "call" for p in st.CALL_PROVIDERS_IR))


class BomberScriptTests(unittest.TestCase):
    def test_canonical_and_fields(self):
        self.assertEqual(sb.canonical("09123456789"), "+989123456789")
        f = sb.fields("+989123456789")
        self.assertEqual(f["local"], "09123456789")
        self.assertEqual(f["intl"], "+989123456789")
        self.assertEqual(f["cc"], "9123456789")
        self.assertEqual(f["nop"], "989123456789")
        self.assertEqual(f["00"], "00989123456789")

    def test_build_request(self):
        entry = {"name": "t", "method": "POST", "url": "https://example.test/auth",
                 "headers": {"User-Agent": "{ua}", "Content-Type": "application/json"},
                 "payload": {"mobile": "{local}", "username": "{nop}"}}
        method, _url, headers, kwargs = sb.build(entry, "+989123456789", "UA-TEST")
        self.assertEqual(method, "POST")
        self.assertEqual(headers["User-Agent"], "UA-TEST")
        self.assertEqual(kwargs["json"], {"mobile": "09123456789", "username": "989123456789"})
        self.assertTrue(all("Firefox/" in ua for ua in sb.USER_AGENTS))


if __name__ == "__main__":
    unittest.main()
