# Calculadora da Taxa ACCM

Calcula a taxa ACCM de competições da WCA: **R$ 1,50 por competidor, por dia em que ele compete**
(o valor é configurável).

🌐 **Site:** https://pedroceccopieri.github.io/taxaaccm/

- **Calcular competição** – digite o ID (ou cole o link) de uma competição da WCA.
  - Competição já publicada → resultados oficiais.
  - Competição em andamento → resultados sincronizados do WCA Live (parcial; valem até a última sincronização).
  - Competição futura → estimativa pelas inscrições aceitas (cada inscrito na 1ª rodada das suas modalidades).
- **Simular competição nova** – informe dias e número de competidores; o site procura competições
  parecidas (mesmo nº de dias, nº de competidores próximo, filtro por país/período) e mostra a média,
  a mediana, a faixa e uma estimativa ajustada (`dias por competidor × competidores × taxa`).

Links diretos: `.../taxaaccm/?comp=PartageOpen2026` abre o cálculo dessa competição.

## Como o cálculo funciona

1. O cronograma e o fuso horário de cada local vêm do WCIF público
   (`/api/v0/competitions/<id>/wcif/public`), então cada rodada é colocada no dia **local** certo.
2. Os resultados vêm de `/api/v0/competitions/<id>/results`.
3. Cada competidor é contado uma vez por dia em que tem algum resultado.
   FMC e Multi-Blind (ou qualquer modalidade com tentativas agendadas separadamente, `-a1`, `-a2`, `-a3`)
   são contadas por tentativa; tentativas `0` (não feitas) e `-2` (DNS) são ignoradas.
4. Se uma rodada ocupa mais de um dia, usa-se o grupo em que o competidor foi escalado; sem essa
   informação, conta no primeiro dia (e o site avisa).

## Estrutura

```
taxa_accm.py                 núcleo em Python (calculate, simulacao) + linha de comando
Taxa ACCM.ipynb              notebook para Colab usando o módulo
docs/                        site (GitHub Pages): index.html, app.js, accm.js (núcleo em JS), style.css
docs/data/competitions.json  base da simulação (gerada automaticamente)
docs/data/cache.json         cache das competições de vários dias já calculadas
scripts/build_data.py        gera a base a partir da exportação da WCA
.github/workflows/update-data.yml  roda o build_data.py todo dia e faz commit da base
tests/                       testes (Python e JS) com uma competição de exemplo
```

## Uso em Python

```bash
pip install -r requirements.txt
python taxa_accm.py PartageOpen2026
python taxa_accm.py --simular 2 75 --pais Brazil
```

```python
from taxa_accm import calculate, simulacao, carregar_base
print(calculate("PartageOpen2026").resumo())
s = simulacao(2, 75, base=carregar_base(), pais="Brazil", desde=2022)
```

## Publicar o site (uma vez só)

1. **Settings → Pages → Build and deployment**: *Deploy from a branch*, branch `main`, pasta `/docs`.
2. **Settings → Actions → General → Workflow permissions**: marque *Read and write permissions*
   (a Action faz commit da base).
3. **Actions → “Atualizar base da simulação” → Run workflow.** Competições de 1 dia são calculadas na hora;
   as de vários dias precisam baixar o cronograma de cada uma (limitado a 1500 por execução para não
   sobrecarregar a WCA). Rode algumas vezes, ou deixe a execução diária completar a base — o resultado
   fica em cache e cada execução só busca as competições novas.

## Testes

```bash
python tests/test_taxa_accm.py
python tests/test_build_data.py
node tests/accm.test.mjs
```
