import { calcular, extrairId, carregarBase, simular, multiplosLocais } from "./accm.js";

const $ = (id) => document.getElementById(id);
const brl = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });
const int = new Intl.NumberFormat("pt-BR");
const dec = new Intl.NumberFormat("pt-BR", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const wcaLink = (id) => `https://www.worldcubeassociation.org/competitions/${encodeURIComponent(id)}`;
const fmtData = (iso, opts = { weekday: "short", day: "2-digit", month: "short", year: "numeric" }) =>
  new Date(iso + "T12:00:00Z").toLocaleDateString("pt-BR", { ...opts, timeZone: "UTC" });

const taxa = () => {
  const v = parseFloat(String($("taxa").value).replace(",", "."));
  return Number.isFinite(v) && v >= 0 ? v : 1.5;
};

// ------------------------------------------------------------------ abas
const abas = { calc: [$("aba-calc"), $("painel-calc")], sim: [$("aba-sim"), $("painel-sim")] };
function mostrar(qual) {
  for (const [k, [aba, painel]] of Object.entries(abas)) {
    aba.setAttribute("aria-selected", k === qual);
    painel.hidden = k !== qual;
  }
  if (qual === "sim") iniciarSimulacao();
}
$("aba-calc").onclick = () => mostrar("calc");
$("aba-sim").onclick = () => mostrar("sim");

// ------------------------------------------------------------------ calcular
const FONTES = {
  oficial: ["Resultados oficiais", ""],
  "wca-live": ["Resultados sincronizados do WCA Live (parcial)", "estimativa"],
  inscricoes: ["Estimativa pelas inscrições aceitas", "estimativa"],
};
let ultimo = null;

function renderCalc() {
  const r = ultimo;
  if (!r) return;
  const t = taxa();
  const [rotulo, classe] = FONTES[r.fonte];
  const linhas = r.porDia.map(([d, n]) =>
    `<tr><td>${fmtData(d)}</td><td class="num">${int.format(n)}</td><td class="num">${brl.format(n * t)}</td></tr>`).join("");
  const avisos = [];
  if (r.fonte === "inscricoes")
    avisos.push("A competição ainda não tem resultados. O cálculo supõe que cada inscrito aceito compete na 1ª rodada de todas as modalidades em que se inscreveu, então o valor final costuma ser um pouco diferente.");
  if (r.fonte === "wca-live")
    avisos.push("Os resultados ainda não foram publicados oficialmente. Estes são os resultados do WCA Live na última vez em que foram sincronizados com o site da WCA; o valor pode mudar até o fim da competição.");
  if (r.semCronograma.length)
    avisos.push(`Estas rodadas não aparecem no cronograma da WCA e ficaram de fora: <b>${r.semCronograma.map(esc).join(", ")}</b>.`);
  if (r.ambiguos)
    avisos.push(`${r.ambiguos} resultado(s) estão em rodadas que ocupam mais de um dia e não têm grupo atribuído; foram contados no primeiro dia da rodada.`);

  $("saida-calc").innerHTML = `
    <div class="resultado">
      <div class="cabeca">
        <div>
          <h2><a href="${wcaLink(r.id)}" target="_blank" rel="noopener">${esc(r.nome)}</a></h2>
          <span class="selo ${classe}">${rotulo}</span>
        </div>
      </div>
      <div class="destaques">
        <div class="destaque principal"><div class="rot">Taxa ACCM</div><div class="val">${brl.format(r.competidorDia * t)}</div></div>
        <div class="destaque"><div class="rot">Competidores</div><div class="val">${int.format(r.competidores)}</div></div>
        <div class="destaque"><div class="rot">Competidor × dia</div><div class="val">${int.format(r.competidorDia)}</div></div>
        <div class="destaque"><div class="rot">Dias</div><div class="val">${r.porDia.length}</div></div>
      </div>
      <table>
        <thead><tr><th>Dia</th><th class="num">Competidores</th><th class="num">Valor</th></tr></thead>
        <tbody>${linhas}</tbody>
        <tfoot><tr><td>Total</td><td class="num">${int.format(r.competidorDia)}</td><td class="num">${brl.format(r.competidorDia * t)}</td></tr></tfoot>
      </table>
      ${avisos.map((a) => `<div class="aviso">${a}</div>`).join("")}
    </div>`;
}

async function executarCalc(id) {
  const btn = $("btn-calc");
  btn.disabled = true;
  $("saida-calc").innerHTML = `<p class="carregando">Buscando ${esc(id)} na WCA…</p>`;
  try {
    ultimo = await calcular(id);
    renderCalc();
    const url = new URL(location.href);
    url.searchParams.set("comp", id);
    history.replaceState(null, "", url);
  } catch (e) {
    ultimo = null;
    const msg = e instanceof TypeError ? "Não foi possível falar com a WCA. Verifique sua conexão." : e.message;
    $("saida-calc").innerHTML = `<div class="erro">${esc(msg)}</div>`;
  } finally {
    btn.disabled = false;
  }
}

$("form-calc").onsubmit = (ev) => {
  ev.preventDefault();
  const id = extrairId($("comp").value);
  if (id) executarCalc(id);
};

// ------------------------------------------------------------------ simular
let base = null;
let carregandoBase = null;

function iniciarSimulacao() {
  if (carregandoBase) return carregandoBase;
  carregandoBase = fetch("data/competitions.json")
    .then((r) => { if (!r.ok) throw new Error(); return r.json(); })
    .then((json) => {
      base = carregarBase(json);
      const contagem = {};
      for (const c of base)
        if (c.competitorDays && !multiplosLocais(c.country)) contagem[c.country] = (contagem[c.country] || 0) + 1;
      const paises = Object.keys(contagem).sort((a, b) => contagem[b] - contagem[a]);
      const sel = $("pais");
      for (const p of paises) sel.add(new Option(p === "Brazil" ? "Brasil" : p, p));
      if (contagem.Brazil) sel.value = "Brazil";
      $("base-info").textContent = `Base da simulação: ${int.format(base.length)} competições, atualizada em ${fmtData(json.generated.slice(0, 10), { day: "2-digit", month: "2-digit", year: "numeric" })}.`;
      renderSim();
    })
    .catch(() => {
      $("saida-sim").innerHTML = `<div class="erro">A base da simulação ainda não está disponível. Ela é gerada pela GitHub Action “Atualizar base da simulação”.</div>`;
    });
  return carregandoBase;
}

function renderSim() {
  if (!base) return;
  const dias = parseInt($("dias").value, 10);
  const competidores = parseInt($("qtd").value, 10);
  if (!(dias > 0 && competidores > 0)) return;
  const t = taxa();
  const pais = $("pais").value || null;
  const s = simular(base, {
    dias, competidores, taxa: t, pais,
    desde: parseInt($("desde").value, 10) || null,
    minimo: Math.max(1, parseInt($("minimo").value, 10) || 15),
  });
  if (!s) {
    $("saida-sim").innerHTML = `<div class="erro">Não há competições de ${dias} dia(s) com esses filtros. Tente ampliar o período ou o país.</div>`;
    return;
  }
  const linhas = s.semelhantes
    .slice().sort((a, b) => b.start.localeCompare(a.start))
    .map((c) => `<tr>
      <td><a href="${wcaLink(c.id)}" target="_blank" rel="noopener">${esc(c.name)}</a></td>
      <td class="col-pais">${esc(c.country === "Brazil" ? "Brasil" : c.country)}</td>
      <td class="col-data">${fmtData(c.start, { month: "short", year: "numeric" })}</td>
      <td class="num">${int.format(c.competitors)}</td>
      <td class="num col-razao">${dec.format(c.competitorDays / c.competitors)}</td>
      <td class="num">${brl.format(c.competitorDays * t)}</td></tr>`).join("");

  $("saida-sim").innerHTML = `
    <div class="resultado">
      <div class="destaques">
        <div class="destaque principal"><div class="rot">Estimativa da taxa</div><div class="val">${brl.format(s.ajustada)}</div></div>
        <div class="destaque"><div class="rot">Média das semelhantes</div><div class="val">${brl.format(s.media)}</div></div>
        <div class="destaque"><div class="rot">Mediana</div><div class="val">${brl.format(s.mediana)}</div></div>
        <div class="destaque"><div class="rot">Faixa</div><div class="val" style="font-size:1.05rem">${brl.format(s.min)} – ${brl.format(s.max)}</div></div>
      </div>
      <p class="explica">Em ${s.semelhantes.length} competições de ${dias} dia(s) com ${int.format(competidores)} ± ${s.janela} competidores,
        cada competidor compareceu em média a <b>${dec.format(s.diasPorCompetidor)}</b> dia(s).
        A estimativa é ${dec.format(s.diasPorCompetidor)} × ${int.format(competidores)} competidores × ${brl.format(t)}.</p>
      <h3>Competições usadas na comparação</h3>
      <div class="tabela-rolagem"><table>
        <thead><tr><th>Competição</th><th class="col-pais">País</th><th class="col-data">Data</th>
          <th class="num">Competidores</th><th class="num col-razao">Dias/competidor</th><th class="num">Taxa</th></tr></thead>
        <tbody>${linhas}</tbody>
      </table></div>
    </div>`;
}

for (const id of ["dias", "qtd", "pais", "desde", "minimo"]) $(id).addEventListener("input", renderSim);
$("form-sim").onsubmit = (ev) => ev.preventDefault();
$("taxa").addEventListener("input", () => { renderCalc(); renderSim(); });

// ------------------------------------------------------------------ início
const inicial = new URL(location.href).searchParams.get("comp");
if (inicial) {
  $("comp").value = inicial;
  executarCalc(extrairId(inicial));
}
if (location.hash === "#simular") mostrar("sim");
