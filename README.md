#  Multas de Trânsito do Estado de São Paulo — Pipeline Data Lakehouse 

Pipeline de dados **ponta a ponta** que processa dados públicos de multas de trânsito **pagas** e **vencidas** de todos os municípios do Estado de São Paulo, seguindo a **arquitetura Medallion (Bronze → Silver → Gold)** sobre **Databricks + Delta Lake**, com transformações em **PySpark**, métricas analíticas em **SQL**, camada analítica complementar em **dbt**, orquestração via **Databricks Bundle (job de 5 tasks)** e qualidade de código garantida por uma suíte de **30 testes pytest**.

| | |
| --- | --- |
| **Volume processado** | ~2,1 milhões de registros brutos (1.376.928 multas pagas + 750.679 vencidas) |
| **Período dos dados** | Novembro/2025 a Setembro/2026 (snapshots mensais) |
| **Tabelas geradas** | 4 Bronze · 6 Silver · 1 Gold + 4 tabelas de métricas + 1 export parquet |
| **Testes** | 30 testes pytest (camadas bronze, silver e gold) + testes dbt + gate de qualidade Great Expectations (9 tabelas) |

---

##  Sobre o Projeto

Os dados brutos são arquivos mensais públicos, no formato CSV, contendo a quantidade de multas de trânsito por município, código de infração, UF da placa e tipo/categoria de veículo — em dois conjuntos: **multas pagas** e **multas vencidas** (não pagas). Como referências de domínio, o projeto usa a **tabela RENAINF de códigos de infração** (258 códigos, com descrição e gravidade) e o **snapshot bronze `infracoes_atualizadas`** (394 códigos com natureza/fator/valor estipulados) — juntos eles enriquecem a dimensão `infracoes` da Silver com a classificação completa de **todos os códigos efetivamente aplicados nas multas**.

O pipeline ingere esses arquivos no Bronze, aplica as regras de negócio no Silver (limpeza, deduplicação de snapshots cumulativos, padronização, geração de chaves e datas) e constrói no Gold as tabelas analíticas e métricas prontas para consumo — incluindo um ranking de **infrações graves por município** exportado em parquet.

Este é um projeto de **portfólio em Data Engineering**, desenvolvido para demonstrar na prática:

- Arquitetura Medallion sobre Delta Lake;
- Engenharia de dados com PySpark e SQL no Databricks;
- Governança de tabelas no Unity Catalog;
- Código testável (funções puras + `main()` como orquestrador) e testes automatizados;
- Camada analítica com dbt e testes de qualidade de dados;
- Boas práticas de organização, logging e configuração centralizada.

---

##  Stack Tecnológica

| Tecnologia | Uso no projeto |
| --- | --- |
| **Databricks** | Plataforma de execução (Spark + Delta Lake + Unity Catalog) |
| **PySpark** | Transformações das camadas Bronze e Silver |
| **SQL** | Métricas e agregações da camada Gold |
| **Delta Lake** | Formato de armazenamento de todas as tabelas (ACID, schema evolution) |
| **dbt** | Camada analítica complementar e testes de qualidade |
| **pytest** | Testes unitários e de regras de negócio |
| **Great Expectations** | Validação de qualidade de dados — gate pós-Gold (9 tabelas) |
| **Git / GitHub** | Versionamento |

---

##  Arquitetura Medallion

```text
CSVs mensais (UC Volume `raw_multas` — Auto Loader incremental)
      │
      ▼
Bronze  — ingestão (src/bronze_pipeline)   → multas_pagas · multas_vencidas · infracoes_codes · infracoes_atualizadas
      │
      ▼
Silver  — tratamento (src/silver_pipeline) → silver_pagas · silver_vencidas · dims (municipios · tipos_veiculo · categorias_veiculo · infracoes)
      │
      ▼
Gold    — métricas  (src/gold_pipeline)    → gold_multas · 4 tabelas de métricas + parquet de infrações graves
      │
      ▼
Qualid. — validação (src/data_quality)  → gate Great Expectations (9 tabelas)
      ▼
dbt     — analítico (dbt/)                  → models silver/gold + testes de qualidade
      │
      ▼
Análise / Dashboards / Consumo
```

###  Bronze — Ingestão

Os CSVs mensais das multas ficam em um **UC Volume de landing** (`workspace.multas_analytics.raw_multas`, subpastas `pagas/` e `vencidas/`) e são ingeridos **incrementalmente com Auto Loader**: um *checkpoint* persistido no volume registra os arquivos já processados, de modo que cada run lê **apenas os CSVs novos** — para incorporar um novo mês, basta soltar o arquivo na pasta e rodar o job. As tabelas Bronze são **append-only** (histórico bruto imutável), cada linha carrega as colunas de rastreabilidade `ARQUIVO_ORIGEM` / `DATA_MODIFICACAO_ARQUIVO` (metadados `_metadata` do Auto Loader), e colunas fora do schema caem em `_rescued_data` — um layout alterado na origem nunca quebra a ingestão.

- **`multas_pagas`** (1.376.928 linhas) — Auto Loader com schema explícito (`SCHEMA_PAID`); o header `QTDE` é padronizado para `QUANTIDADE` após a leitura (o Auto Loader casa colunas **por nome**, diferente do batch antigo que casava por posição);
- **`multas_vencidas`** (750.679 linhas) — Auto Loader com schema explícito (`SCHEMA_OVERDUE`), substituindo a antiga inferência de schema;
- **`infracoes_codes`** (258 linhas) — tabela RENAINF de códigos de infração, com **sanitização dos nomes de colunas** (espaços, parênteses e acentos especiais → `_`) para compatibilidade com Delta;
- **`infracoes_atualizadas`** (394 linhas) — **snapshot da dimensão `infracoes` já estipulada** (natureza, fator e valor para todos os códigos aplicados nas multas), mantido **fora do caminho de escrita do pipeline**: nenhum run o apaga, e é a **referência primária** da dimensão na Silver. Novas estipulações entram por MERGE nesta tabela.

###  Silver — Tratamento e Regras de Negócio

O coração do pipeline. Principais transformações aplicadas:

1. **Padronização**: as colunas das vencidas são renomeadas ao layout das pagas (`QTDE` → `QUANTIDADE`, `NOME_MUNICIPIO` → `MUNICIPIO`);
2. **Filtro de qualidade**: remoção de registros com `MUNICIPIO` nulo (não informado);
3. **Tratamento de nulos**: `QUANTIDADE` nula conta como 1 multa (fillna nas pagas; coluna `QUANTIDADE_AJUSTADA` nas vencidas);
4. **Deduplicação de snapshots cumulativos**: as vencidas são reportadas em *todos* os meses subsequentes — o pipeline mantém apenas o primeiro registro de cada multa (dedup por chave da multa ordenada por `ANO`/`MES`);
5. **Agregação no grain** (município, infração, UF da placa, tipo/categoria do veículo, mês, ano) somando as quantidades;
6. **Geração de chave**: `ID_MULTA` sequencial e coluna `DATA` (`MES` + `ANO` → data `yyyy-MM`);
7. **Dimensões**: `municipios` (645 linhas), `tipos_veiculo` e `categorias_veiculo` — uniões distintas das duas fontes, com chaves sequenciais geradas na Silver;
8. **Dimensão `infracoes`** (395 códigos — **um por código efetivamente aplicado nas multas**): enriquecida primeiro pelo snapshot bronze `infracoes_atualizadas` (**referência primária**) e, como fallback, pela RENAINF `infracoes_codes` (natureza derivada da gravidade, fator multiplicador e valores: `GRAVISSIMA` × fator; base por natureza — LEVE 88,38 / MÉDIA 130,16 / GRAVE 195,23 / GRAVÍSSIMA 293,47). Códigos sem referência em nenhum dos dois entram como `DESCONHECIDA` / `'Não informado'` com valores NULL; códigos mortos da RENAINF (nunca aplicados nas multas) são excluídos. Logo após a escrita, o patch SQL **`data/classificacao_infracoes.sql`** re-aplica via MERGE a classificação manual dos **170 códigos sem correspondência na RENAINF** — de modo que as estipulações sobrevivam a qualquer run (dupla proteção: snapshot + patch);
9. **Enriquecimento**: coluna `STATUS` (`PAGA` / `VENCIDA`) marcando a origem de cada registro para a consolidação no Gold.

Tabelas geradas: `silver_pagas` (268.607), `silver_vencidas` (144.503), `municipios` (645), `tipos_veiculo`, `categorias_veiculo` e `infracoes` (395).

> **Governança das estipulações**: gravidade/fator/valor de novos códigos devem ser estipulados no **`data/classificacao_infracoes.sql`** ou por MERGE no bronze **`infracoes_atualizadas`** — nunca diretamente na dim silver `infracoes`, que é reconstruída (e re-patcheada) a cada run.

###  Gold — Consolidação e Métricas

A tabela **`gold_multas`** (413.110 linhas · 3.255.280 multas) é construída nesta camada pelo `gold_lake.py`: união das duas silver (`unionByName`), preenchimento de veículos não identificados (`TIPO`/`CATEGORIA` nulos) como `'Nao Identificado'`, troca das descrições de veículo pelas **chaves surrogate** (`ID_TIPO_VEICULO` / `ID_CATEGORIA_VEICULO`) e **`VALOR_TOTAL` = `QUANTIDADE` × `VALOR_ESTIMADO`** via join com a dimensão `infracoes` (soma total ≈ **R$ 1,76 bilhão**).

Sobre a `gold_multas` são construídas quatro tabelas de métricas em SQL (+ dimensão `infracoes` na métrica de gravidade) e um export em parquet. Todas gravadas no mesmo schema **`multas_analytics`** (catálogo `workspace`) das demais tabelas:

| Métrica | Regra de negócio |
| --- | --- |
| **`multas_metricas_municipios`** | Total de vencidas por município com classificação de impacto: **ALTO** (> 250), **MEDIO** (> 100), **BAIXA**; municípios sem correspondência agrupados em `'OUTROS'` |
| **`multas_metricas_veiculo`** | Total de vencidas por tipo de veículo |
| **`multas_metricas_gravidade`** | Total por natureza/mês/ano, via join com a **dimensão `infracoes`** da Silver (`NATUREZA` estipulada — GRAVISSIMA/GRAVE/MEDIA/LEVE); sem bucket `'DESCONHECIDA'`, pois todos os 394 códigos estão classificados |
| **`quantidade_multas_pagas_por_veiculo`** | Multas pagas por data e tipo de veículo na janela 30/10/2025 – 01/09/2026, classificadas **HIGH QUANTITY** (> 50.000), **MEDIUM QUANTITY** (> 20.000) e **LOW QUANTITY** |
| **Parquet exportado** | Infrações **gravíssimas** por município (`NATUREZA = 'GRAVISSIMA'` na dimensão `infracoes`, somente vencidas) → `data/multas_gravidade_per_municipality.parquet`. Em job compute serverless o export é *best-effort* (o task registra um aviso e segue se o filesystem for somente leitura) |

>  O join das métricas de gravidade usa a dimensão `infracoes`, cuja chave `CODIGO_INFRACAO` já é a string composta (`5010-0`) usada pela `gold_multas` — não é mais necessário o `CONCAT` sobre as colunas brutas da RENAINF.

###  Premissas de Valores (`VALOR_TOTAL`)

O `VALOR_TOTAL` é uma **estimativa para fins analíticos** — não o valor oficial arrecadado, pois os CSVs da SEFAZ/DETRAN não trazem o valor por multa. Premissas adotadas:

| Natureza | Valor base (R$) |
| --- | --- |
| LEVE | 88,38 |
| MÉDIA | 130,16 |
| GRAVE | 195,23 |
| GRAVÍSSIMA | 293,47 (× fator multiplicador em caso de agravante: 2× a 100×) |

- **`VALOR_ESTIMADO`** = valor base × fator (quando a gravíssima tem agravante) e **`VALOR_TOTAL`** = `QUANTIDADE` × `VALOR_ESTIMADO`;
- **170 códigos** sem correspondência na RENAINF foram classificados **manualmente** (herança do código-base + análise da descrição conforme CTB / Lei 14.071/2021) — registro completo em `data/classificacao_infracoes.sql` (patch MERGE) e `data/codigos_sem_gravidade.csv`;
- **Pendentes de confirmação junto ao CONTRAN**: `5002-0` (estipulado GRAVÍSSIMA 3×) e `7757-1` (estipulado MÉDIA);
- Os valores base seguem a tabela de multas vigente na data da análise e não refletem reajustes posteriores.

---

##  Estrutura do Projeto

```text
Traffic-Tickets-SP-Databricks/
├── data/                      # CSVs mensais de origem + parquet exportado + classificacao_infracoes.sql (patch de estipulações)
├── dbt/                        # projeto dbt (dbt_multas): models, macros e testes
├── notebook_qa/                # notebook de execução do dbt + logs
├── resources/                  # definição do job orquestrado (traffic_tickets_pipeline.job.yml)
├── src/
│   ├── common/                 # módulo compartilhado entre os pipelines
│   │   ├── config.py           #   constantes: caminhos e nomes de tabelas (fonte única de verdade)
│   │   ├── spark_utils.py      #   SparkSession compartilhada
│   │   ├── logging_utils.py    #   logging padronizado
│   │   └── io_delta.py         #   escrita Delta (overwrite + overwriteSchema) e métricas via SQL
│   ├── bronze_pipeline/        # bronze_lake.py — CSV → Delta
│   ├── silver_pipeline/        # silver_lake.py — regras de negócio, dimensões e grain
│   ├── gold_pipeline/          # gold_lake.py — métricas SQL + parquet
│   └── data_quality/          # gx_validation.py — gate de qualidade Great Expectations
├── tests/                      # suíte pytest (30 testes) — ver tests/README.md
├── databricks.yml              # bundle (DAB): job traffic-tickets-sp-medallion (5 tasks)
├── .env.example                # template de configuração — copie para .env
├── .gitignore
└── README.md
```

###  Módulo comum (`src/common`)

Todo o "encanamento" (plumbing) do pipeline foi extraído para um módulo compartilhado:

- **`config.py`** — único lugar para mudar quando o catálogo ou o diretório de dados mudar;
- **`io_delta.py`** — `write_delta_table()` (overwrite com `overwriteSchema` quando a tabela já existe) e `write_metric_from_sql()`;
- **`spark_utils.py`** / **`logging_utils.py`** — sessão Spark e logging padronizados.

Cada pipeline é composto por **funções puras e testáveis** + um `main()` como orquestrador — importar os módulos **não executa** o pipeline (guard `if __name__ == "__main__"`).

---

##  Como Executar

**Pré-requisitos**: workspace Databricks com compute habilitado para Spark e os arquivos CSV em `data/`.

Os pipelines devem ser executados **na ordem** (cada camada consome a anterior):

```text
1. src/bronze_pipeline/bronze_lake.py
2. src/silver_pipeline/silver_lake.py
3. src/gold_pipeline/gold_lake.py
4. src/data_quality/gx_validation.py   # opcional — gate de qualidade (Great Expectations)
```

Cada script pode ser executado como arquivo no Databricks (o `sys.path` é resolvido a partir da localização do próprio arquivo — portável entre usuários e pastas). As tabelas são gravadas no schema **`multas_analytics`** (catálogo `workspace`) — **incluindo as 4 tabelas de métricas do Gold**, que antes aterrissavam em `workspace.default` por usarem nomes não qualificados (corrigido em dez/2026: os nomes agora saem qualificados de `src/common/config.py`, fonte única de verdade).

**Execução orquestrada (recomendada)**: o projeto é um **Databricks Bundle** (`databricks.yml` + `resources/traffic_tickets_pipeline.job.yml`) que empacota o pipeline completo no job **`traffic-tickets-sp-medallion`** com 5 tasks encadeadas — `bronze_lake` → `silver_lake` → `gold_lake` → `gx_validation` → `dbt_build` (o dbt roda como task nativa via `dbt build`). Deploy e execução:

```text
databricks bundle deploy --target dev   # publica o job com as 5 tasks
databricks jobs run-now <job-id>         # executa o pipeline ponta a ponta
```

>  Configuração centralizada no arquivo **`.env`** na raiz do projeto (copie de **`.env.example`**; o `.env` é ignorado pelo Git): defina `MULTAS_SRC`, `MULTAS_CATALOG` e `MULTAS_DATA_DIR` ali — ou como variáveis de ambiente — sem editar código.

---

##  Testes

A suíte pytest em `tests/` cobre as três camadas — **30 testes, todos passando**:

- **Bronze**: sanitização de colunas (incluindo cabeçalhos reais da RENAINF), schema estrito, leitura de CSV e registro de fontes (`SOURCES`);
- **Silver**: todas as funções puras — renomeação, filtro de nulos, `QUANTIDADE_AJUSTADA`, dedup de snapshots (mantém o mais antigo), agregação por grain, `ID_MULTA`, datas, dimensões (municípios, tipos, categorias), a dimensão `infracoes` (precedência do snapshot bronze sobre a RENAINF, fallbacks `'Não informado'`/`DESCONHECIDA`, exclusão de códigos mortos da RENAINF) e o mapeamento de colunas (`RENAME_MAP`) — mais um teste estrutural do patch `classificacao_infracoes.sql` (170 códigos únicos, fator só em gravíssima);
- **Gold**: as regras de negócio do SQL **executadas de verdade** contra DataFrames toy (thresholds 50.000/20.000, janela de datas, filtro `VENCIDA`/`PAGA`), o registro de métricas (`METRICS`) e o export parquet.

Os testes **nunca escrevem** nas tabelas reais: usam temp views descartáveis e o `tmp_path` do pytest. Instruções de execução (local e Databricks) em [`tests/README.md`](tests/README.md).

---

##  Qualidade de Dados — Great Expectations

Além das constraints de DDL e dos testes do dbt, o projeto tem um **gate de qualidade de dados** com **Great Expectations** — o script `src/data_quality/gx_validation.py` roda depois do Gold, valida **9 tabelas** e devolve **exit code 1** se qualquer expectativa falhar, podendo gatear um job logo após o `gold_lake.py`.

**Expectativas por camada:**

| Camada | O que valida |
| --- | --- |
| **Bronze** (`multas_pagas`, `multas_vencidas`) | Tabela não vazia; `ID_MUNICIPIO`, `CODIGO_INFRACAO`, `UF_PLACA_VEICULO` e `ANO` não nulos; código no formato `<código>-<desdobramento>` (ex.: `5010-0`); `ANO` entre 2024 e 2030. Nulos em `MUNICIPIO` **não** são afirmados — o caso do ID 7261 é um problema conhecido da fonte, tratado no Silver |
| **Silver** (`silver_pagas`, `silver_vencidas`) | `MUNICIPIO` **não nulo** (o tripwire que detectaria uma regressão do filtro do bug 7261); grain de 8 colunas **único**; `QUANTIDADE ≥ 0`; `MES` 1–12; `STATUS` fixo por tabela |
| **Gold** (`gold_multas`) | Grain de 7 colunas único; chaves não nulas; **integridade referencial** — `ID_TIPO_VEICULO` e `ID_CATEGORIA_VEICULO` precisam existir nas dimensões (value sets lidos ao vivo); `STATUS` ∈ (`PAGA`, `VENCIDA`) |
| **Dimensões / referência** | `municipios`, `tipos_veiculo`, `categorias_veiculo`: chave única e não nula + descrição não nula; `infracoes_codes`: tabela não vazia |

**Como executar** (requer `%pip install great-expectations` no compute):

```text
python src/data_quality/gx_validation.py                        # exit 1 se algo falhar
MULTAS_GX_SOFT_FAIL=1 python src/data_quality/gx_validation.py # modo somente relatório
```

**Como o script funciona por dentro** (fluxo GX 1.x, um por tabela, em `run_suite()`):

1. `spark.table(...)` lê a tabela Delta como DataFrame;
2. `ctx.data_sources.add_spark()` + `add_dataframe_asset()` registram a fonte Spark;
3. `add_batch_definition_whole_dataframe()` define o lote = a tabela inteira;
4. `ExpectationSuite` + `ValidationDefinition` + `Checkpoint` ligam 1 asset a 1 conjunto de regras e empacotam a execução;
5. `checkpoint.run(batch_parameters={"dataframe": df})` executa e devolve métricas por expectativa (`unexpected_count`) — falhas viram relatório, não exceções; quem decide abortar é o `main()` (exit code).

Os nomes das tabelas vêm de `src/common/config.py` (fonte única de verdade) e o `main()` carrega os IDs reais das dimensões para checar integridade referencial contra o estado atual dos dados. Última verificação de execução: **9/9 tabelas passaram**.

---

##  dbt 

O projeto inclui o projeto dbt **`dbt_multas`** como camada analítica complementar, consumindo as tabelas do pipeline:

- **Models**: `quantity_municipios` (silver) · `quantity_per_vehicle_type`, `percentage_per_vehicle`, `quantity_per_month_paid`, `variation_per_municipality`, `top_variation_infractions` (gold);
- **Macros**: `sum_columns` (soma dinâmica de colunas);
- **Tests dbt**: unicidade (ex.: `TIPO_VEICULO` em `quantity_per_vehicle_type`) e campos obrigatórios não nulos.

A execução é feita pelo notebook em `notebook_qa/`, com logs versionados em `notebook_qa/logs/`.

###  Análises de variação mensal (SQL standalone)

Os arquivos de variação mensal (`variation_per_municipality`, `top_variation_infractions` e `fines_pct_variation`) foram convertidos dos templates dbt (Jinja) para **SQL standalone**, executáveis diretamente no editor SQL do Databricks — o editor não interpreta `{{ source(...) }}` / `{% macro %}`. Eles consultam `workspace.multas_analytics.gold_multas` e `municipios` pelo nome completo, os meses saem como texto `yyyy-MM` e cada cabeçalho documenta os literais ajustáveis (código da infração, limiar de variação, base mínima, status).

**Convenção de status**: os **models** de variação (`variation_per_municipality`, `top_variation_infractions`) consideram **somente multas pagas** (`STATUS = 'PAGA'`); a **macro** `fines_pct_variation` não filtra por status (pagas e vencidas), com o filtro opcional documentado no próprio cabeçalho.

---

##  Objetivos do Projeto

- Demonstrar uma implementação prática e completa da arquitetura Medallion;
- Aplicar técnicas modernas de Data Engineering com Databricks, Delta Lake e Unity Catalog;
- Integrar PySpark, SQL, dbt e pytest em um único pipeline;
- Implementar boas práticas de modelagem, testabilidade e qualidade de dados;
- Criar uma solução analítica ponta a ponta baseada em dados públicos reais.

---

##  Autor

**Ricardo Souza Hernandes**

Projeto desenvolvido para fins de estudo, portfólio e demonstração de conhecimentos em:

Data Engineering · Databricks · Delta Lake · PySpark · SQL · dbt · Data Modeling · Data Quality · Analytics Engineering
