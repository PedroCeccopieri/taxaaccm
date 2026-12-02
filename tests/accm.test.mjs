// Testes do núcleo JS (rodar: node tests/accm.test.mjs)
import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import { calcularDeDados, simular, extrairId, multiplosLocais } from "../docs/accm.js";

const fx = (n) => JSON.parse(readFileSync(new URL(`./fixtures/${n}.json`, import.meta.url)));
const wcif = fx("wcif"), results = fx("results"), esp = fx("expected");

function confere(r, e) {
  assert.deepEqual(Object.fromEntries(r.porDia), e.days);
  assert.equal(r.competidorDia, e.competitorDays);
  assert.equal(r.competidores, e.competitors);
  assert.equal(r.ambiguos, 0);
  assert.deepEqual(r.semCronograma, []);
}
const a = calcularDeDados("TestOpen2026", wcif, results);
assert.equal(a.fonte, "oficial"); confere(a, esp.official);
const b = calcularDeDados("TestOpen2026", wcif, []);
assert.equal(b.fonte, "inscricoes"); confere(b, esp.registrations);

assert.equal(extrairId("https://www.worldcubeassociation.org/competitions/PartageOpen2026#general-info"), "PartageOpen2026");
assert.equal(extrairId(" PartageOpen2026 "), "PartageOpen2026");

const base = Array.from({ length: 10 }, (_, i) => ({ id: `C${i}`, country: "Brazil", start: "2024-01-01", days: 2,
  competitors: 70 + i, competitorDays: Math.trunc((70 + i) * 1.6) }));
base.push({ id: "FMCAmericas", country: "XM", start: "2024-01-01", days: 2, competitors: 75, competitorDays: 120 });
assert.ok(multiplosLocais("XO") && multiplosLocais("XS") && !multiplosLocais("Brazil"));
const s = simular(base, { dias: 2, competidores: 75, minimo: 3 });
assert.deepEqual(new Set(s.semelhantes.map((c) => c.id)), new Set(["C4", "C5", "C6"]));
console.log("ok: js");
