"""Teste offline do scripts/build_data.py com uma exportação sintética."""
import io
import json
import sys
import tempfile
import zipfile
from pathlib import Path
from unittest import mock

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ / "scripts"))
import build_data as b  # noqa: E402

WCIF = json.loads((RAIZ / "tests/fixtures/wcif.json").read_text())
RESULTS = json.loads((RAIZ / "tests/fixtures/results.json").read_text())


def _zip(path):
    comps = ("id\tname\tcountry_id\tyear\tmonth\tday\tend_month\tend_day\n"
             "TestOpen2026\tTest Open 2026\tBrazil\t2026\t10\t17\t10\t18\n"
             "OneDay2026\tOne Day 2026\tBrazil\t2026\t5\t1\t5\t1\n"
             "NoSched2015\tNo Sched 2015\tPeru\t2015\t12\t31\t1\t1\n"
             "FMCSA2026\tFMC South America 2026\tXS\t2026\t3\t7\t3\t7\n")
    res = ["id\tcompetition_id\tevent_id\tround_type_id\tperson_id"]
    att = ["result_id\tattempt_number\tvalue"]
    for i, r in enumerate(RESULTS, 1):
        res.append(f"{i}\tTestOpen2026\t{r['event_id']}\t{r['round_type_id']}\t{r['wca_id']}")
        att += [f"{i}\t{n}\t{v}" for n, v in enumerate(r["attempts"], 1)]
    res += ["100\tOneDay2026\t333\t1\tX1", "101\tOneDay2026\t333\t1\tX2", "102\tOneDay2026\t222\t1\tX1",
            "200\tNoSched2015\t333\t1\tY1", "300\tFMCSA2026\t333fm\tf\tZ1"]
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("WCA_export_competitions.tsv", comps)
        z.writestr("WCA_export_results.tsv", "\n".join(res) + "\n")
        z.writestr("WCA_export_result_attempts.tsv", "\n".join(att) + "\n")


def test_build():
    with tempfile.TemporaryDirectory() as d:
        d = Path(d)
        _zip(d / "e.zip")
        wcifs = {"TestOpen2026": WCIF, "NoSched2015": None}
        with mock.patch.object(b, "SAIDA", d / "c.json"), mock.patch.object(b, "CACHE", d / "cache.json"), \
             mock.patch.object(b, "baixar_wcif", side_effect=lambda s, cid: wcifs[cid]), \
             mock.patch.object(sys, "argv", ["x", "--export", str(d / "e.zip")]):
            b.main()
        out = json.loads((d / "c.json").read_text())
        rows = {r[0]: dict(zip(out["fields"], r)) for r in out["rows"]}
        assert rows["TestOpen2026"]["competitorDays"] == 6 and rows["TestOpen2026"]["days"] == 2
        assert rows["OneDay2026"]["competitorDays"] == 2 and rows["OneDay2026"]["days"] == 1
        assert "FMCSA2026" not in rows
        assert rows["NoSched2015"]["days"] == 2 and rows["NoSched2015"]["competitorDays"] is None


if __name__ == "__main__":
    test_build(); print("ok test_build")
