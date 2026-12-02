// Núcleo da Calculadora da Taxa ACCM (mesma lógica do taxa_accm.py).
// Taxa = soma, em cada dia, dos competidores distintos naquele dia × taxa por pessoa.

export const TAXA_POR_PESSOA = 1.5;
export const WCA_API = "https://www.worldcubeassociation.org/api/v0";

const ROUND_TYPE_ORDER = Object.fromEntries([..."0h1d2e3gbcf"].map((t, i) => [t, i]));
const NAO_TENTOU = new Set([0, -2]); // 0 = sem tentativa, -2 = DNS

// ------------------------------------------------------------------ cronograma

const fmtCache = new Map();
function dataLocal(iso, tz) {
  let fmt = fmtCache.get(tz);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat("en-CA", { timeZone: tz, year: "numeric", month: "2-digit", day: "2-digit" });
    fmtCache.set(tz, fmt);
  }
  return fmt.format(new Date(iso)); // YYYY-MM-DD
}

export class Cronograma {
  constructor(wcif) {
    const s = wcif.schedule || {};
    this.inicio = s.startDate || null;
    this.numDias = s.numberOfDays || 0;
    this.datasPorCodigo = new Map(); // "333-r1" -> Set(datas)
    this.dataAtividade = new Map();  // id -> data
    this.codigoRaiz = new Map();     // id -> código da atividade de topo
    for (const venue of s.venues || []) {
      const tz = venue.timezone || "UTC";
      for (const room of venue.rooms || [])
        for (const act of room.activities || []) this.#indexar(act, tz, act.activityCode || "");
    }
  }
  #indexar(act, tz, raiz) {
    const data = dataLocal(act.startTime, tz);
    this.dataAtividade.set(act.id, data);
    this.codigoRaiz.set(act.id, raiz);
    if (act.activityCode === raiz && !raiz.startsWith("other")) {
      if (!this.datasPorCodigo.has(raiz)) this.datasPorCodigo.set(raiz, new Set());
      this.datasPorCodigo.get(raiz).add(data);
    }
    for (const f of act.childActivities || []) this.#indexar(f, tz, raiz);
  }
  get vazio() { return this.datasPorCodigo.size === 0; }
  tem(c) { return this.datasPorCodigo.has(c); }
}

// ------------------------------------------------------------------ cálculo

/** resultados: [{pessoa, evento, rodada, tentativas:[int]}] */
export function competidoresPorDia(resultados, cron, atribuicoes = new Map()) {
  const dias = new Map();
  let ambiguos = 0;
  const semCronograma = [];
  const diaUnico = cron.vazio && cron.numDias === 1 ? cron.inicio : null;

  const add = (d, p) => { if (!dias.has(d)) dias.set(d, new Set()); dias.get(d).add(p); };
  const escolher = (codigo, pessoa) => {
    const datas = cron.datasPorCodigo.get(codigo);
    if (!datas) return null;
    if (datas.size === 1) return datas.values().next().value;
    for (const aid of atribuicoes.get(pessoa) || [])
      if (cron.codigoRaiz.get(aid) === codigo && cron.dataAtividade.has(aid)) return cron.dataAtividade.get(aid);
    ambiguos++;
    return [...datas].sort()[0];
  };

  for (const r of resultados) {
    if (diaUnico) { add(diaUnico, r.pessoa); continue; }
    const base = `${r.evento}-r${r.rodada}`;
    const porTentativa = [1, 2, 3].some((i) => cron.tem(`${base}-a${i}`));
    if (porTentativa) {
      r.tentativas.forEach((v, i) => {
        if (NAO_TENTOU.has(v)) return;
        const d = escolher(`${base}-a${i + 1}`, r.pessoa) || escolher(base, r.pessoa);
        d ? add(d, r.pessoa) : semCronograma.push(`${base}-a${i + 1}`);
      });
    } else {
      const d = escolher(base, r.pessoa);
      d ? add(d, r.pessoa) : semCronograma.push(base);
    }
  }
  return { dias, ambiguos, semCronograma };
}

export function numerarRodadas(pares) {
  const tipos = new Map();
  for (const [e, t] of pares) {
    if (!tipos.has(e)) tipos.set(e, new Set());
    tipos.get(e).add(t);
  }
  const mapa = new Map();
  for (const [e, ts] of tipos)
    [...ts].sort((a, b) => (ROUND_TYPE_ORDER[a] ?? 99) - (ROUND_TYPE_ORDER[b] ?? 99))
      .forEach((t, i) => mapa.set(`${e}|${t}`, i + 1));
  return mapa;
}

export function resultadosDaApi(api) {
  const rod = numerarRodadas(api.map((r) => [r.event_id, r.round_type_id]));
  return api.map((r) => ({
    pessoa: r.wca_id || r.name,
    evento: r.event_id,
    rodada: rod.get(`${r.event_id}|${r.round_type_id}`),
    tentativas: r.attempts || [],
  }));
}

export function resultadosDoWcif(wcif) {
  const out = [];
  for (const ev of wcif.events || [])
    for (const rd of ev.rounds || []) {
      const n = Number(rd.id.split("-r").pop());
      for (const res of rd.results || [])
        out.push({ pessoa: String(res.personId), evento: ev.id, rodada: n,
                   tentativas: (res.attempts || []).map((a) => a.result ?? 0) });
    }
  return out;
}

export function resultadosDasInscricoes(wcif) {
  const out = [];
  for (const p of wcif.persons || []) {
    const reg = p.registration || {};
    if (reg.status !== "accepted" || reg.isCompeting === false) continue;
    for (const ev of reg.eventIds || [])
      out.push({ pessoa: String(p.registrantId), evento: ev, rodada: 1, tentativas: [1, 1, 1] });
  }
  return out;
}

function atribuicoes(wcif, chave) {
  const m = new Map();
  for (const p of wcif.persons || []) {
    const k = chave === "wca" ? p.wcaId : String(p.registrantId);
    if (!k) continue;
    m.set(k, (p.assignments || []).filter((a) => a.assignmentCode === "competitor").map((a) => a.activityId));
  }
  return m;
}

/** Calcula a partir dos JSONs já baixados (wcif público + /results). */
export function calcularDeDados(compId, wcif, oficiais) {
  const cron = new Cronograma(wcif);
  let resultados, fonte, chave;
  const sincronizados = resultadosDoWcif(wcif);
  if (oficiais && oficiais.length) [resultados, fonte, chave] = [resultadosDaApi(oficiais), "oficial", "wca"];
  else if (sincronizados.length) [resultados, fonte, chave] = [sincronizados, "wca-live", "reg"];
  else [resultados, fonte, chave] = [resultadosDasInscricoes(wcif), "inscricoes", "reg"];

  if (cron.vazio && cron.numDias !== 1)
    throw new Error("Esta competição tem vários dias e não tem cronograma cadastrado na WCA.");
  if (!resultados.length)
    throw new Error("A competição ainda não tem resultados nem inscrições aceitas públicas.");

  const { dias, ambiguos, semCronograma } = competidoresPorDia(resultados, cron, atribuicoes(wcif, chave));
  const porDia = [...dias.entries()].map(([d, s]) => [d, s.size]).sort(([a], [b]) => a.localeCompare(b));
  return {
    id: compId,
    nome: wcif.name || compId,
    fonte,
    porDia,
    competidores: new Set(resultados.map((r) => r.pessoa)).size,
    competidorDia: porDia.reduce((s, [, n]) => s + n, 0),
    ambiguos,
    semCronograma: [...new Set(semCronograma)].sort(),
  };
}

async function getJson(url) {
  const r = await fetch(url);
  if (r.status === 404) throw new Error("Competição não encontrada na WCA. Confira o ID.");
  if (!r.ok) throw new Error(`A WCA respondeu ${r.status}. Tente de novo em instantes.`);
  return r.json();
}

export async function calcular(compId) {
  const [wcif, oficiais] = await Promise.all([
    getJson(`${WCA_API}/competitions/${encodeURIComponent(compId)}/wcif/public`),
    getJson(`${WCA_API}/competitions/${encodeURIComponent(compId)}/results`).catch(() => []),
  ]);
  return calcularDeDados(compId, wcif, oficiais);
}

/** Aceita o ID ou um link da WCA. */
export function extrairId(texto) {
  const t = texto.trim();
  const m = t.match(/competitions\/([A-Za-z0-9]+)/);
  return m ? m[1] : t.replace(/[^A-Za-z0-9]/g, "");
}

// ------------------------------------------------------------------ simulação

// Competições em vários locais ao mesmo tempo (ex.: FMC Americas) usam países fictícios
// da WCA: XA, XE, XF, XM, XN, XO, XS, XW.
export const multiplosLocais = (pais) => /^X[A-Z]$/.test(pais || "");

export function carregarBase(json) {
  const f = json.fields;
  return json.rows.map((r) => Object.fromEntries(f.map((k, i) => [k, r[i]])));
}

const media = (xs) => xs.reduce((a, b) => a + b, 0) / xs.length;
const mediana = (xs) => {
  const s = [...xs].sort((a, b) => a - b), m = s.length >> 1;
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

export function simular(base, { dias, competidores, taxa = TAXA_POR_PESSOA, minimo = 10, pais = null, desde = null }) {
  const cand = base.filter((c) => c.days === dias && c.competitorDays && !multiplosLocais(c.country)
    && (!pais || c.country === pais) && (!desde || Number(c.start.slice(0, 4)) >= desde));
  if (!cand.length) return null;
  cand.sort((a, b) => Math.abs(a.competitors - competidores) - Math.abs(b.competitors - competidores));
  const janela = Math.abs(cand[Math.min(minimo, cand.length) - 1].competitors - competidores);
  const sem = cand.filter((c) => Math.abs(c.competitors - competidores) <= janela);
  const taxas = sem.map((c) => c.competitorDays * taxa);
  const razoes = sem.map((c) => c.competitorDays / c.competitors);
  return {
    semelhantes: sem, janela,
    media: media(taxas), mediana: mediana(taxas), min: Math.min(...taxas), max: Math.max(...taxas),
    diasPorCompetidor: media(razoes),
    ajustada: media(razoes) * competidores * taxa,
  };
}
