"""
Gera docs/data/competitions.json, a base usada pela simulação (no site e no Python).

Para cada competição com resultados na WCA calcula:
  days            dias de competição
  competitors     competidores distintos
  competitorDays  soma de competidores por dia (taxa = competitorDays * taxa por pessoa)
                  null quando não dá para calcular (sem cronograma na WCA, rodada fora do cronograma...)

Competições de 1 dia não precisam de cronograma (competitorDays = competitors).
Para as de vários dias baixamos o WCIF (cronograma + fuso). Como resultados publicados
não mudam, o valor fica guardado em docs/data/cache.json e só competições novas são
buscadas a cada execução (limite em MAX_FETCH para não sobrecarregar a API da WCA).

Uso:
    python scripts/build_data.py                  # baixa a exportação da WCA
    python scripts/build_data.py --export arq.zip # usa um zip já baixado
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))

from taxa_accm import (  # noqa: E402
    Cronograma, Resultado, competidores_por_dia, numerar_rodadas, multiplos_locais, _atribuicoes,
)

EXPORT_URL = "https://www.worldcubeassociation.org/export/results/v2/tsv"
WCIF_URL = "https://www.worldcubeassociation.org/api/v0/competitions/{}/wcif/public"
SAIDA = RAIZ / "docs" / "data" / "competitions.json"
CACHE = RAIZ / "docs" / "data" / "cache.json"
CAMPOS = ["id", "name", "country", "start", "days", "competitors", "competitorDays"]


# --------------------------------------------------------------------------- #
# Leitura da exportação
# --------------------------------------------------------------------------- #

def baixar_export(destino: Path) -> Path:
    print("Baixando exportação da WCA...", flush=True)
    with requests.get(EXPORT_URL, stream=True, timeout=600) as r:
        r.raise_for_status()
        with open(destino, "wb") as f:
            for bloco in r.iter_content(1 << 20):
                f.write(bloco)
    return destino


def _arquivo(z: zipfile.ZipFile, tabela: str) -> str:
    alvo = f"wca_export_{tabela}.tsv"
    for nome in z.namelist():
        if nome.lower().endswith(alvo):
            return nome
    raise FileNotFoundError(alvo)


def ler(z: zipfile.ZipFile, tabela: str, **kw) -> pd.DataFrame:
    with z.open(_arquivo(z, tabela)) as f:
        return pd.read_csv(f, sep="\t", quoting=3, keep_default_na=False, na_values=[""], **kw)


def dias_competicao(c: pd.DataFrame) -> pd.DataFrame:
    if "start_date" in c and "end_date" in c:
        ini = pd.to_datetime(c["start_date"])
        fim = pd.to_datetime(c["end_date"])
    else:
        ini = pd.to_datetime(dict(year=c["year"], month=c["month"], day=c["day"]))
        fim = pd.to_datetime(dict(year=c["year"], month=c["end_month"], day=c["end_day"]))
        fim = fim.where(fim >= ini, fim + pd.DateOffset(years=1))  # competição na virada do ano
    c = c.assign(start=ini.dt.strftime("%Y-%m-%d"), days=(fim - ini).dt.days + 1)
    return c


# --------------------------------------------------------------------------- #
# WCIF
# --------------------------------------------------------------------------- #

def baixar_wcif(session: requests.Session, comp_id: str):
    """Retorna o WCIF, None se não existir (404) ou lança exceção em erro temporário."""
    for i in range(5):
        r = session.get(WCIF_URL.format(comp_id), timeout=60)
        if r.status_code == 404:
            return None
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** i * 2)
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def calcular(comp_id: str, wcif: dict | None, resultados: list[Resultado]):
    """-> (competitorDays | None, motivo)"""
    if wcif is None:
        return None, "sem WCIF"
    cron = Cronograma(wcif)
    if cron.vazio and cron.num_dias != 1:
        return None, "sem cronograma"
    dias, _, faltando = competidores_por_dia(resultados, cron, _atribuicoes(wcif, "wca"))
    if faltando:
        return None, "fora do cronograma: " + ", ".join(sorted(set(faltando))[:5])
    return sum(len(p) for p in dias.values()), ""


# --------------------------------------------------------------------------- #
# Principal
# --------------------------------------------------------------------------- #

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", help="zip da exportação já baixado")
    ap.add_argument("--max-fetch", type=int, default=int(os.environ.get("MAX_FETCH", 1500)))
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()

    zip_path = Path(args.export) if args.export else baixar_export(Path(tempfile.gettempdir()) / "wca.zip")
    z = zipfile.ZipFile(zip_path)

    comps = ler(z, "competitions")
    comps = dias_competicao(comps)
    pais = "country_id" if "country_id" in comps else "countryId"
    comps = comps[["id", "name", pais, "start", "days"]].rename(columns={pais: "country"})
    # Competições em vários locais (XA, XE, XM, XO, XS...) não entram na simulação
    comps = comps[~comps["country"].map(multiplos_locais)]

    print("Lendo resultados...", flush=True)
    res = ler(z, "results", usecols=["id", "competition_id", "event_id", "round_type_id", "person_id"],
              dtype={"event_id": str, "round_type_id": str})
    n_comp = res.groupby("competition_id")["person_id"].nunique().rename("competitors")
    comps = comps.merge(n_comp, left_on="id", right_index=True)

    cache: dict = json.loads(CACHE.read_text()) if CACHE.exists() else {}

    # 1 dia: não precisa de cronograma
    um_dia = comps["days"] == 1
    for cid, n in comps.loc[um_dia, ["id", "competitors"]].itertuples(index=False):
        cache[cid] = [int(n), int(n), ""]

    # Vários dias: só as que não estão no cache (ou cujo nº de competidores mudou)
    multi = comps.loc[~um_dia].sort_values("start", ascending=False)
    pendentes = [
        cid for cid, n in multi[["id", "competitors"]].itertuples(index=False)
        if cid not in cache or cache[cid][0] != n
    ][: args.max_fetch]
    print(f"{len(multi)} competições de vários dias, {len(pendentes)} para buscar agora", flush=True)

    if pendentes:
        res_p = res[res["competition_id"].isin(pendentes)]
        ids = set(res_p["id"])
        partes = []
        with z.open(_arquivo(z, "result_attempts")) as f:
            for bloco in pd.read_csv(f, sep="\t", usecols=["result_id", "attempt_number", "value"],
                                     chunksize=2_000_000):
                partes.append(bloco[bloco["result_id"].isin(ids)])
        att = pd.concat(partes).sort_values(["result_id", "attempt_number"])
        tentativas = att.groupby("result_id")["value"].agg(list).to_dict()

        por_comp: dict[str, list] = {}
        for cid, grupo in res_p.groupby("competition_id"):
            rodadas = numerar_rodadas(list(zip(grupo["event_id"], grupo["round_type_id"])))
            por_comp[cid] = [
                Resultado(p, e, rodadas[(e, t)], tentativas.get(rid, []))
                for rid, e, t, p in grupo[["id", "event_id", "round_type_id", "person_id"]].itertuples(index=False)
            ]
        n_por_comp = dict(zip(multi["id"], multi["competitors"]))

        session = requests.Session()
        session.headers["User-Agent"] = "taxaaccm (github.com/PedroCeccopieri/taxaaccm)"

        def tarefa(cid):
            return cid, baixar_wcif(session, cid)

        feitos = 0
        with ThreadPoolExecutor(args.workers) as ex:
            futuros = [ex.submit(tarefa, cid) for cid in pendentes]
            for fut in as_completed(futuros):
                try:
                    cid, wcif = fut.result()
                except Exception as e:  # erro temporário: tenta de novo na próxima execução
                    print("  erro:", e, flush=True)
                    continue
                valor, motivo = calcular(cid, wcif, por_comp.get(cid, []))
                cache[cid] = [int(n_por_comp[cid]), valor, motivo]
                feitos += 1
                if feitos % 100 == 0:
                    print(f"  {feitos}/{len(pendentes)}", flush=True)

    # Saída
    linhas = []
    for c in comps.sort_values("start", ascending=False).itertuples(index=False):
        entrada = cache.get(c.id)
        cd = entrada[1] if entrada and entrada[0] == c.competitors else None
        linhas.append([c.id, c.name, c.country, c.start, int(c.days), int(c.competitors), cd])

    SAIDA.parent.mkdir(parents=True, exist_ok=True)
    gerado = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    SAIDA.write_text(json.dumps({"generated": gerado, "fields": CAMPOS, "rows": linhas},
                                ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    CACHE.write_text(json.dumps(dict(sorted(cache.items())), ensure_ascii=False, separators=(",", ":")),
                     encoding="utf-8")

    ok = sum(1 for l in linhas if l[-1] is not None)
    faltam = sum(1 for cid, n in multi[["id", "competitors"]].itertuples(index=False)
                 if cid not in cache or cache[cid][0] != n)
    print(f"{len(linhas)} competições, {ok} com taxa calculada, {faltam} ainda pendentes", flush=True)


if __name__ == "__main__":
    main()
