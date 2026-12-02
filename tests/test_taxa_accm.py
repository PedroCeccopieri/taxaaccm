"""Testes offline do núcleo Python (rodar: python -m pytest tests ou python tests/test_taxa_accm.py)."""
import json
import sys
from pathlib import Path
from unittest import mock

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))
import taxa_accm as t  # noqa: E402

FIX = RAIZ / "tests" / "fixtures"
WCIF = json.loads((FIX / "wcif.json").read_text())
RESULTS = json.loads((FIX / "results.json").read_text())
ESPERADO = json.loads((FIX / "expected.json").read_text())


def _calc(results):
    with mock.patch.object(t, "baixar_wcif", return_value=WCIF), \
         mock.patch.object(t, "baixar_resultados", return_value=results):
        return t.calculate("TestOpen2026")


def _confere(c, esp):
    assert c.competidores_por_dia == esp["days"], c.competidores_por_dia
    assert c.competidores_dia == esp["competitorDays"]
    assert c.competidores == esp["competitors"]
    assert c.taxa == esp["competitorDays"] * 1.5
    assert c.ambiguos == 0 and not c.sem_cronograma


def test_oficial():
    c = _calc(RESULTS)
    assert c.fonte == "resultados oficiais"
    _confere(c, ESPERADO["official"])


def test_inscricoes():
    c = _calc([])
    assert c.fonte.startswith("estimativa")
    _confere(c, ESPERADO["registrations"])


def test_um_dia_sem_cronograma():
    wcif = {"schedule": {"startDate": "2015-01-01", "numberOfDays": 1, "venues": []}}
    cron = t.Cronograma(wcif)
    dias, _, faltando = t.competidores_por_dia(t.resultados_da_api(RESULTS), cron)
    assert {d: len(p) for d, p in dias.items()} == {"2015-01-01": 4} and not faltando


def test_simulacao():
    base = [
        {"id": f"C{i}", "country": "Brazil", "start": "2024-01-01", "days": 2,
         "competitors": 70 + i, "competitorDays": int((70 + i) * 1.6)}
        for i in range(10)
    ] + [{"id": "X", "country": "Brazil", "start": "2024-01-01", "days": 1, "competitors": 75, "competitorDays": 75},
         {"id": "FMCAmericas", "country": "XM", "start": "2024-01-01", "days": 2, "competitors": 75, "competitorDays": 120}]
    s = t.simulacao(2, 75, base=base, minimo=3)
    assert {c["id"] for c in s["semelhantes"]} == {"C4", "C5", "C6"}
    assert abs(s["dias_por_competidor"] - 1.6) < 0.02
    assert t.multiplos_locais("XO") and t.multiplos_locais("XS") and not t.multiplos_locais("Brazil")


def test_brl():
    assert t.brl(9) == "R$ 9,00"
    assert t.brl(1234.5) == "R$ 1.234,50"
    assert t.brl(1234567.891) == "R$ 1.234.567,89"


if __name__ == "__main__":
    for nome, f in list(globals().items()):
        if nome.startswith("test_"):
            f(); print("ok", nome)
