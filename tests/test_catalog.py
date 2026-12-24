import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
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

    def test_rotation_and_stop(self):
        with tempfile.TemporaryDirectory() as d, patch.dict(os.environ,{"MPSTATS_TOKEN":"test"}):
            p=Path(d)/"proxies.txt"
            p.write_text("http://proxy.example:8080\nsocks5://proxy2.example:1080\n")
            p.chmod(0o600)
            seen=[]
            def request(*args):
                seen.append(args[-1])
                return (200,"",[dict(id=123,name="Test",final_price=199)]) if len(seen)==1 else (429,"300",None)
            a=SimpleNamespace(start="2026-12-20",end="2026-12-21",pages=4,page_size=1,delay=2,category="Test",region="unspecified",proxy_file=str(p))
            with patch.object(wb.time,"sleep"):
                result=wb.fetch(self.db,a,request=request)
            self.assertEqual(seen,["http://proxy.example:8080","socks5://proxy2.example:1080"])
            self.assertEqual(result["stored"],1)
            self.assertEqual(result["stop_reason"],"provider_error")
            with patch.object(wb.time,"sleep"):
                self.assertEqual(wb.fetch(self.db,a,request=request)["stop_reason"],"error")
            self.assertEqual(len(seen),2)

    def test_no_retry_on_403(self):
        calls=[]
        with patch.dict(os.environ,{"MPSTATS_TOKEN":"test"}):
            a=SimpleNamespace(start="2026-12-20",end="2026-12-21",pages=4,page_size=1,delay=2,category="Test",region="unspecified",proxy_file=None)
            def request(*args):
                calls.append(args)
                return 403,"",None
            self.assertEqual(wb.fetch(self.db,a,request=request)["stop_reason"],"provider_error")
            self.assertEqual(len(calls),1)

    def test_response_schema(self):
        with self.assertRaises(wb.CatalogError):
            wb.extract_rows({"error":"failure"})


if __name__ == "__main__":
    unittest.main()
