"""
Calculadora da Taxa ACCM.

A taxa é cobrada por competidor por dia em que ele compete:
    taxa = (soma, em cada dia, do número de competidores distintos naquele dia) * TAXA_POR_PESSOA

Como funciona:
  * O cronograma e o fuso horário de cada local vêm do WCIF público da WCA.
  * Os resultados (com as tentativas) vêm de /api/v0/competitions/<id>/results.
  * O cronograma é indexado em dicionários, então cada resultado é resolvido em O(1).
  * A simulação usa uma base pré-calculada (docs/data/competitions.json, gerada pela
    GitHub Action), por isso é instantânea.

Uso rápido:
    python taxa_accm.py PartageOpen2026
    python taxa_accm.py --simular 2 75
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo

TAXA_POR_PESSOA = 1.5

WCA_API = "https://www.worldcubeassociation.org/api/v0"
DADOS_URL = "https://pedroceccopieri.github.io/taxaaccm/data/competitions.json"

# Ordem dos tipos de rodada da WCA. Ordenando os tipos presentes em uma modalidade,
# a posição + 1 é o número da rodada no WCIF ("333-r1", "333-r2"...).
#   0/h = qualificatória, 1/d = 1ª rodada, 2/e = 2ª, 3/g = semifinal, b = B final, c/f = final
ROUND_TYPE_ORDER = {t: i for i, t in enumerate("0h1d2e3gbcf")}


def brl(valor: float) -> str:
    """Formata em reais no padrão brasileiro: 1234.5 -> 'R$ 1.234,50'."""
    texto = f"{valor:,.2f}"  # padrão americano: 1,234.50
    return "R$ " + texto.replace(",", "X").replace(".", ",").replace("X", ".")

# Valores de tentativa que significam "não compareceu": 0 = sem tentativa, -2 = DNS
NAO_TENTOU = {0, -2}


# --------------------------------------------------------------------------- #
# Cronograma
# --------------------------------------------------------------------------- #

def _data_local(iso: str, tz: str) -> str:
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return dt.astimezone(ZoneInfo(tz)).date().isoformat()


class Cronograma:
    """Índice do cronograma de uma competição, montado a partir do WCIF."""

    def __init__(self, wcif: dict):
        sched = wcif.get("schedule") or {}
        self.inicio: str | None = sched.get("startDate")
        self.num_dias: int = sched.get("numberOfDays") or 0
        self.datas_por_codigo: dict[str, set[str]] = defaultdict(set)
        self.data_atividade: dict[int, str] = {}      # id da atividade (qualquer nível) -> data
        self.codigo_raiz: dict[int, str] = {}         # id da atividade -> código da atividade de topo

        for venue in sched.get("venues") or []:
            tz = venue.get("timezone") or "UTC"
            for room in venue.get("rooms") or []:
                for act in room.get("activities") or []:
                    self._indexar(act, tz, act.get("activityCode", ""))

    def _indexar(self, act: dict, tz: str, raiz: str):
        data = _data_local(act["startTime"], tz)
        self.data_atividade[act["id"]] = data
        self.codigo_raiz[act["id"]] = raiz
        eh_topo = act.get("activityCode") == raiz
        if eh_topo and not raiz.startswith("other"):
            self.datas_por_codigo[raiz].add(data)
        for filho in act.get("childActivities") or []:
            self._indexar(filho, tz, raiz)

    @property
    def vazio(self) -> bool:
        return not self.datas_por_codigo

    def tem(self, codigo: str) -> bool:
        return codigo in self.datas_por_codigo


# --------------------------------------------------------------------------- #
# Cálculo
# --------------------------------------------------------------------------- #

@dataclass
class Resultado:
    pessoa: str           # WCA ID, registrantId ou nome — só precisa ser único
    evento: str           # "333", "333fm"...
    rodada: int           # 1, 2, 3...
    tentativas: list[int] # valores das tentativas


@dataclass
class Calculo:
    competicao: str
    fonte: str
    competidores_por_dia: dict[str, int]
    competidores: int
    taxa_por_pessoa: float = TAXA_POR_PESSOA
    ambiguos: int = 0                       # rodadas em mais de um dia sem atribuição de grupo
    sem_cronograma: list[str] = field(default_factory=list)  # rodadas que não estão no cronograma

    @property
    def competidores_dia(self) -> int:
        return sum(self.competidores_por_dia.values())

    @property
    def taxa(self) -> float:
        return self.competidores_dia * self.taxa_por_pessoa

    def resumo(self) -> str:
        linhas = [f"{self.competicao} ({self.fonte})"]
        for dia, n in sorted(self.competidores_por_dia.items()):
            linhas.append(f"  {dia}: {n} competidores -> {brl(n * self.taxa_por_pessoa)}")
        linhas.append(f"  Total: {self.competidores_dia} competidor-dia -> {brl(self.taxa)}")
        if self.sem_cronograma:
            linhas.append(f"  Atenção: rodadas fora do cronograma: {', '.join(sorted(set(self.sem_cronograma)))}")
        if self.ambiguos:
            linhas.append(f"  Atenção: {self.ambiguos} resultados em rodadas que ocupam mais de um dia")
        return "\n".join(linhas)


def competidores_por_dia(resultados: list[Resultado], cron: Cronograma, atribuicoes: dict[str, list[int]] | None = None) -> tuple[dict[str, set[str]], int, list[str]]:
    """Distribui cada pessoa nos dias em que competiu.

    `atribuicoes` (opcional): pessoa -> ids de atividades em que ela foi escalada
    como competidora. Usado para desempatar rodadas que ocupam mais de um dia.
    """
    atribuicoes = atribuicoes or {}
    dias: dict[str, set[str]] = defaultdict(set)
    ambiguos = 0
    sem_cronograma: list[str] = []

    # Competição de 1 dia sem cronograma cadastrado: todo mundo no mesmo dia.
    dia_unico = cron.inicio if (cron.vazio and cron.num_dias == 1) else None

    def escolher(codigo: str, pessoa: str) -> str | None:
        nonlocal ambiguos
        datas = cron.datas_por_codigo.get(codigo)
        if not datas:
            return None
        if len(datas) == 1:
            return next(iter(datas))
        for aid in atribuicoes.get(pessoa, ()):
            if cron.codigo_raiz.get(aid) == codigo and aid in cron.data_atividade:
                return cron.data_atividade[aid]
        ambiguos += 1
        return min(datas)

    for r in resultados:
        if dia_unico:
            dias[dia_unico].add(r.pessoa)
            continue

        base = f"{r.evento}-r{r.rodada}"
        por_tentativa = any(cron.tem(f"{base}-a{i}") for i in range(1, 4))

        if por_tentativa:  # FMC / MBLD: cada tentativa pode ser em um dia diferente
            for i, valor in enumerate(r.tentativas, start=1):
                if valor in NAO_TENTOU:
                    continue
                data = escolher(f"{base}-a{i}", r.pessoa) or escolher(base, r.pessoa)
                if data:
                    dias[data].add(r.pessoa)
                else:
                    sem_cronograma.append(f"{base}-a{i}")
        else:
            data = escolher(base, r.pessoa)
            if data:
                dias[data].add(r.pessoa)
            else:
                sem_cronograma.append(base)

    return dias, ambiguos, sem_cronograma


def numerar_rodadas(linhas: list[tuple[str, str]]) -> dict[tuple[str, str], int]:
    """(evento, round_type_id) -> número da rodada, para uma competição."""
    tipos: dict[str, set[str]] = defaultdict(set)
    for evento, tipo in linhas:
        tipos[evento].add(tipo)
    mapa = {}
    for evento, ts in tipos.items():
        for i, t in enumerate(sorted(ts, key=lambda t: ROUND_TYPE_ORDER.get(t, 99)), start=1):
            mapa[(evento, t)] = i
    return mapa


# --------------------------------------------------------------------------- #
# Fontes de dados (API da WCA)
# --------------------------------------------------------------------------- #

def _get_json(url: str, session=None, tentativas: int = 4):
    import time
    import requests

    s = session or requests
    for i in range(tentativas):
        r = s.get(url, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** i)
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def baixar_wcif(comp_id: str, session=None) -> dict:
    return _get_json(f"{WCA_API}/competitions/{comp_id}/wcif/public", session)


def baixar_resultados(comp_id: str, session=None) -> list[dict]:
    return _get_json(f"{WCA_API}/competitions/{comp_id}/results", session)


def resultados_da_api(api_results: list[dict]) -> list[Resultado]:
    rodadas = numerar_rodadas([(r["event_id"], r["round_type_id"]) for r in api_results])
    return [
        Resultado(
            pessoa=r.get("wca_id") or r["name"],
            evento=r["event_id"],
            rodada=rodadas[(r["event_id"], r["round_type_id"])],
            tentativas=list(r.get("attempts") or []),
        )
        for r in api_results
    ]


def resultados_do_wcif(wcif: dict) -> list[Resultado]:
    """Resultados do WCA Live gravados no WCIF (estado da última sincronização)."""
    saida = []
    for ev in wcif.get("events") or []:
        for rd in ev.get("rounds") or []:
            n = int(rd["id"].split("-r")[-1])
            for res in rd.get("results") or []:
                saida.append(Resultado(
                    pessoa=str(res["personId"]), evento=ev["id"], rodada=n,
                    tentativas=[a.get("result", 0) for a in res.get("attempts") or []],
                ))
    return saida


def resultados_das_inscricoes(wcif: dict) -> list[Resultado]:
    """Estimativa antes da competição: inscritos aceitos competindo na 1ª rodada de cada modalidade."""
    saida = []
    for p in wcif.get("persons") or []:
        reg = p.get("registration") or {}
        if reg.get("status") != "accepted" or reg.get("isCompeting") is False:
            continue
        for ev in reg.get("eventIds") or []:
            saida.append(Resultado(str(p["registrantId"]), ev, 1, [1, 1, 1]))
    return saida


def _atribuicoes(wcif: dict, chave: str) -> dict[str, list[int]]:
    saida = {}
    for p in wcif.get("persons") or []:
        k = p.get("wcaId") if chave == "wca" else str(p.get("registrantId"))
        if not k:
            continue
        saida[k] = [a["activityId"] for a in p.get("assignments") or []
                    if a.get("assignmentCode") == "competitor"]
    return saida


def calculate(comp_id: str, taxa_por_pessoa: float = TAXA_POR_PESSOA, session=None) -> Calculo:
    """Calcula a taxa de uma competição.

    Usa, nesta ordem: resultados oficiais -> resultados sincronizados do WCA Live -> inscrições aceitas (estimativa).
    """
    wcif = baixar_wcif(comp_id, session)
    cron = Cronograma(wcif)

    oficiais = baixar_resultados(comp_id, session)
    if oficiais:
        resultados, fonte, chave = resultados_da_api(oficiais), "resultados oficiais", "wca"
    elif (sincronizados := resultados_do_wcif(wcif)):
        resultados, fonte, chave = sincronizados, "resultados parciais sincronizados do WCA Live", "reg"
    else:
        resultados, fonte, chave = resultados_das_inscricoes(wcif), "estimativa pelas inscrições", "reg"

    if cron.vazio and cron.num_dias != 1:
        raise ValueError(f"{comp_id}: competição de vários dias sem cronograma na WCA")

    dias, ambiguos, faltando = competidores_por_dia(resultados, cron, _atribuicoes(wcif, chave))
    return Calculo(
        competicao=comp_id,
        fonte=fonte,
        competidores_por_dia={d: len(p) for d, p in dias.items()},
        competidores=len({r.pessoa for r in resultados}),
        taxa_por_pessoa=taxa_por_pessoa,
        ambiguos=ambiguos,
        sem_cronograma=faltando,
    )


# --------------------------------------------------------------------------- #
# Simulação
# --------------------------------------------------------------------------- #

def multiplos_locais(pais: str | None) -> bool:
    """Competições em vários locais ao mesmo tempo (ex.: FMC Americas) usam países
    fictícios da WCA: XA (Ásia), XE (Europa), XF (África), XM (Américas),
    XN (América do Norte), XO (Oceania), XS (América do Sul), XW (Mundo)."""
    return bool(re.fullmatch(r"X[A-Z]", pais or ""))


def carregar_base(caminho_ou_url: str = DADOS_URL) -> list[dict]:
    """Lê a base pré-calculada (gerada por scripts/build_data.py)."""
    if caminho_ou_url.startswith("http"):
        dados = _get_json(caminho_ou_url)
    else:
        with open(caminho_ou_url, encoding="utf-8") as f:
            dados = json.load(f)
    campos = dados["fields"]
    return [dict(zip(campos, linha)) for linha in dados["rows"]]


def simulacao(
    dias: int,
    competidores: int,
    base: list[dict] | None = None,
    taxa_por_pessoa: float = TAXA_POR_PESSOA,
    minimo: int = 10,
    pais: str | None = None,
    desde: int | None = None,
) -> dict:
    """Estima a taxa de uma competição futura olhando competições parecidas.

    Procura competições com o mesmo número de dias e número de competidores
    dentro de uma janela ±k, aumentando k até achar pelo menos `minimo` competições.
    Competições em vários locais (XA, XE, XM, XO, XS...) ficam de fora.
    """
    base = base if base is not None else carregar_base()
    candidatas = [
        c for c in base
        if c["days"] == dias and c["competitorDays"]
        and not multiplos_locais(c["country"])
        and (pais is None or c["country"] == pais)
        and (desde is None or int(c["start"][:4]) >= desde)
    ]
    if not candidatas:
        raise ValueError("Não existem competições com essa quantidade de dias (e filtros).")

    candidatas.sort(key=lambda c: abs(c["competitors"] - competidores))
    janela = abs(candidatas[min(minimo, len(candidatas)) - 1]["competitors"] - competidores)
    semelhantes = [c for c in candidatas if abs(c["competitors"] - competidores) <= janela]

    taxas = [c["competitorDays"] * taxa_por_pessoa for c in semelhantes]
    razoes = [c["competitorDays"] / c["competitors"] for c in semelhantes]
    return {
        "semelhantes": semelhantes,
        "janela": janela,
        "media": statistics.mean(taxas),
        "mediana": statistics.median(taxas),
        "min": min(taxas),
        "max": max(taxas),
        # Estimativa ajustada: dias médios por competidor * competidores * taxa
        "ajustada": statistics.mean(razoes) * competidores * taxa_por_pessoa,
        "dias_por_competidor": statistics.mean(razoes),
    }


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def _main():
    ap = argparse.ArgumentParser(description="Calculadora da Taxa ACCM")
    ap.add_argument("competicao", nargs="?", help="ID da competição na WCA, ex.: PartageOpen2026")
    ap.add_argument("--simular", nargs=2, type=int, metavar=("DIAS", "COMPETIDORES"))
    ap.add_argument("--taxa", type=float, default=TAXA_POR_PESSOA)
    ap.add_argument("--pais", help="Filtra a simulação por país (ex.: Brazil)")
    ap.add_argument("--base", default=DADOS_URL, help="Caminho/URL do competitions.json")
    args = ap.parse_args()

    if args.simular:
        s = simulacao(*args.simular, base=carregar_base(args.base), taxa_por_pessoa=args.taxa, pais=args.pais)
        print(f"Competições semelhantes: {len(s['semelhantes'])} (±{s['janela']} competidores)")
        print(f"Média: {brl(s['media'])} | Mediana: {brl(s['mediana'])} | "
              f"Faixa: {brl(s['min'])} – {brl(s['max'])}")
        dias_pc = f"{s['dias_por_competidor']:.2f}".replace(".", ",")
        print(f"Estimativa ajustada: {brl(s['ajustada'])} ({dias_pc} dias/competidor)")
    elif args.competicao:
        print(calculate(args.competicao, args.taxa).resumo())
    else:
        ap.print_help()


if __name__ == "__main__":
    _main()
