import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch
import wb_catalog as wb


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.db = wb.connect(":memory:")
        self.item = dict(sku=12345678, name="Тестовые наушники", brand="Пример", seller="Пример", price_rub="1 299,90 ₽")

    def tearDown(self):
        self.db.close()

    def test_import_history(self):
        self.assertEqual(wb.ingest(self.db,[self.item],"import","2026-12-20","Москва")[0],1)
        self.assertEqual(wb.ingest(self.db,[self.item],"import","2026-12-20","Москва")[0],0)
        self.assertEqual(wb.ingest(self.db,[dict(self.item, price_rub="999")],"import","2026-12-21","Москва")[0],1)
        self.assertEqual(wb.search(self.db,"НАУШНИКИ")[0]["price_rub"],"999.00")
        self.assertEqual(len(wb.search(self.db,history=True)),2)

    def test_invalid_price(self):
        n,errors=wb.ingest(self.db,[dict(self.item,price_rub="неизвестно")],"import","2026-12-20","Москва")
        self.assertEqual(n,0)
        self.assertEqual(len(errors),1)

    def test_numeric_fields(self):
        self.assertEqual(wb.money("1 234,56 ₽"),123456)
        for val in ("NaN","-1",True,"Infinity"):
            with self.assertRaises(wb.CatalogError):
                wb.money(val)

    def test_source_region_separation(self):
        for region in ("Москва","Казань"):
            wb.ingest(self.db,[self.item],"import","2026-12-20",region)
        self.assertEqual(len(wb.search(self.db)),2)

    def test_csv_json(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"items.csv"
            p.write_text("sku;name;price_rub\n123;Тест;199\n",encoding="utf8")
            self.assertEqual(wb.read_rows(p)[0]["sku"],"123")
            p=Path(d)/"items.json"
            p.write_text('{"data":[{"sku":123}]}')
            self.assertEqual(wb.read_rows(p)[0]["sku"],123)

    def test_proxy_file_preserves_first_occurrence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "proxies.txt"
            path.write_text("# routes\nhttp://a:80\nsocks5h://b:1080\nhttp://a:80\n")
            path.chmod(0o600)
            self.assertEqual(wb.proxy_list(path), ["http://a:80", "socks5h://b:1080"])

    def fetch_with_routes(self, request, routes):
        args = SimpleNamespace(start="2026-12-20", end="2026-12-21", pages=4,
                               page_size=1, delay=2, category="Test",
                               region="unspecified", proxy_file="proxies.txt")
        with patch.dict(os.environ, {"MPSTATS_TOKEN": "test"}), \
             patch.object(wb, "proxy_list", return_value=routes):
            return wb.fetch(self.db, args, request=request)

    def test_retry_same_page_after_cooldown(self):
        now = [1000.0]
        def advance(seconds):
            now[0] += seconds

        request = Mock(side_effect=[
            (200, "", [dict(id=123, name="Test", final_price=199)]),
            (429, "300", None),
            (200, "", [dict(id=124, name="Test", final_price=200)]),
            (200, "", []),
        ])
        with patch.object(wb.time, "time", side_effect=lambda: now[0]), \
             patch.object(wb.time, "sleep", side_effect=advance) as sleep:
            result = self.fetch_with_routes(request, ["a", "b"])
        self.assertEqual([c.args[-3:] for c in request.call_args_list],
                         [(0, 1, "a"), (1, 2, "b"), (1, 2, "a"), (2, 3, "b")])
        self.assertEqual(sleep.call_args_list, [call(2), call(300), call(2)])
        self.assertEqual(result, dict(stored=2, pages=2, stop_reason="empty", errors=[]))

    def test_proxy_failure_and_exhaustion(self):
        request = Mock(side_effect=[
            wb.ProxyError("offline"), (200, "", [dict(id=123, name="Test", final_price=199)]),
            wb.ProxyError("offline"), wb.ProxyError("offline"),
        ])
        with patch.object(wb.time, "sleep"):
            result = self.fetch_with_routes(request, ["a", "b"])
        self.assertEqual([c.args[-3:] for c in request.call_args_list],
                         [(0, 1, "a"), (0, 1, "b"), (1, 2, "a"), (1, 2, "b")])
        self.assertEqual(result["stored"], 1)
        self.assertEqual(result["errors"][0]["page"], 2)
        self.assertEqual(result["errors"][0]["attempts"], 2)

    def test_exhausted_rate_limit_persists(self):
        request = Mock(return_value=(429, "", None))
        with patch.object(wb.time, "sleep"):
            result = self.fetch_with_routes(request, [None])
            self.assertEqual(result["stop_reason"], "provider_error")
            self.assertEqual(self.fetch_with_routes(request, ["a", "b"])["stop_reason"], "error")
        self.assertEqual(request.call_count, 1)

    def test_no_retry_on_provider_denial(self):
        for status in (401, 403):
            request = Mock(return_value=(status, "", None))
            with patch.object(wb.time, "sleep"):
                result = self.fetch_with_routes(request, ["a", "b"])
            self.assertEqual(result["stop_reason"], "provider_error")
            self.assertEqual(request.call_count, 1)

    def test_proxy_denial_vs_provider_denial(self):
        with patch.object(wb.subprocess, "run") as run:
            run.return_value = SimpleNamespace(returncode=56, stdout=b"\n000\n403\n")
            with self.assertRaises(wb.ProxyError):
                wb.request_category("test", "Test", "d1", "d2", 0, 1, "http://a:80")
            run.return_value = SimpleNamespace(returncode=0, stdout=b"\n403\n200\n")
            self.assertEqual(wb.request_category("test", "Test", "d1", "d2", 0, 1, "http://a:80"),
                             (403, "", None))

    def test_retry_after_date(self):
        with patch.object(wb.time, "time", return_value=0):
            self.assertEqual(wb.retry_seconds("Thu, 01 Jan 1970 00:01:30 GMT", 600), 90)

    def test_response_schema(self):
        with self.assertRaises(wb.CatalogError):
            wb.extract_rows({"error":"failure"})


if __name__ == "__main__":
    unittest.main()
