# ☕ Serra Alta Coffee Co. — Lakehouse Analytics & Medallion Architecture (Microsoft Fabric)

> Pipeline completo e 100% incremental de Engenharia de Dados ponta a ponta para extração, limpeza, modelagem dimensional e consolidação analítica de uma torrefação de cafés especiais *omnichannel*, utilizando **PostgreSQL (Neon)** e **Microsoft Fabric Lakehouse** na arquitetura **Raw → Bronze → Silver → Gold**.

---

# 📖 Introdução

Empresas *omnichannel* operam simultaneamente em múltiplos canais — e-commerce, lojas físicas, marketplaces, vendas B2B e clubes de assinatura. Consolidar pedidos, assinaturas, catálogo de produtos, fornecedores e transações de pagamento diretamente do banco transacional (OLTP) para análises gerenciais traz gargalos de performance e riscos à operação.

Este projeto resolve esse problema construindo uma plataforma moderna de **Data Lakehouse no Microsoft Fabric**, simulando a operação da empresa fictícia **Serra Alta Coffee Co.**. O pipeline extrai dados incrementais de um banco **PostgreSQL (Neon)**, armazena arquivos brutos na camada **Raw** do OneLake e evolui os dados em tabelas **Delta Lake** pelas camadas **Bronze, Silver e Gold**, entregando um modelo dimensional (*Star Schema*) pronto para consumo analítico.

---

# 🎯 Problema de Negócio

O sistema transacional da **Serra Alta Coffee Co.** é normalizado em 9 tabelas (3FN) no PostgreSQL e apresenta desafios comuns de ambientes reais de produção:

* **Dados distribuídos e normalizados:** informações de produto e fazenda fornecedora ficam em tabelas separadas, exigindo junções constantes para análise.
* **Inconsistências de entrada (sujeira OLTP):** nomes de clientes com caixa mista e espaços duplicados, e-mails sem padronização, estados misturando sigla e nome por extenso (`"SP"` vs `"São Paulo"`), descontos alternando entre `0.00` e `NULL`, e métodos de pagamento com grafias diferentes (`"PIX"` vs `"Credit Card"`).
* **Ciclo de vida mutável:** pedidos avançam de status ao longo dos dias (`pending → paid → roasting → shipped → delivered` ou `cancelled`), assinaturas pausam ou cancelam, e pagamentos recusados geram retentativas.
* **Risco de cargas lentas e duplicadas:** reextrair tabelas inteiras todos os dias não escala, e reprocessamentos sem idempotência geram duplicidades.

O objetivo deste projeto é construir um pipeline **modular, idempotente e incremental de ponta a ponta** que resolva esses desafios até a camada analítica Gold.

---

# 🚀 Objetivos

* Automatizar a ingestão incremental do **PostgreSQL (Neon)** via **Watermark (`updated_at`)** com janela fechada e controle em tabela Delta (`meta.watermark_control`).
* Armazenar os dados extraídos na camada **Raw** (`OneLake Files/`) em formato **Parquet**, particionados por tabela e data (`ano=YYYY/mes=MM/dia=DD`).
* Construir a camada **Bronze** em **Delta Lake** particionada por `_ingestion_date`, com metadados técnicos de linhagem e **idempotência via `replaceWhere`**.
* Construir a camada **Silver** aplicando deduplicação, limpeza de strings/UFs/nulos, padronização de domínios e **`MERGE INTO` (Upsert)**.
* Modelar a camada **Gold** em **Star Schema** (5 Dimensões + 3 Fatos) com atualização **incremental via `MERGE`** e *surrogate keys* estáveis.
* Orquestrar todo o fluxo de forma modular e dependente através do pipeline **`pl_orchestrator`** no Microsoft Fabric, com versionamento nativo via **Fabric Git Integration**.
* Garantir qualidade de código, integridade estrutural dos artefatos do Fabric e validação das transformações Silver com **CI automatizado (GitHub Actions, Ruff e Pytest + PySpark local)**.
* Automatizar o **CD (Deploy Contínuo)** para promover o `data_lakehouse`, os 5 Notebooks e os 5 Pipelines de `Dev` para o workspace **`Serra Alta - Prod`** usando **`fabric-cicd`** e Service Principal (Microsoft Entra ID).

---

# 🏗 Arquitetura

```mermaid
flowchart LR
    PG[("Neon PostgreSQL<br/>(9 tabelas 3FN)")] -->|"pl_ingest_postgres_raw<br/>(Watermark Incremental)"| RAW["OneLake Files/raw/<br/>(Parquet por ano/mês/dia)"]
    RAW -->|"pl_raw_to_bronze<br/>(nb_01: replaceWhere)"| BRONZE[("Tables: bronze.*<br/>Delta particionada por data")]
    BRONZE -->|"pl_bronze_to_silver<br/>(nb_02: Limpeza + MERGE)"| SILVER[("Tables: silver.*<br/>Dados limpos e tipados")]
    SILVER -->|"pl_silver_to_gold<br/>(nb_03: Star Schema + MERGE)"| GOLD[("Tables: gold.*<br/>5 Dimensões + 3 Fatos")]
```

## Ilustração da Arquitetura

<img width="1672" height="941" alt="Arquitetura Lakehouse da Serra Alta Coffee" src="https://github.com/user-attachments/assets/b4a689e7-7e14-463e-a118-32e50199c888" />

---

# ⚙ Tecnologias Utilizadas

### Linguagens
* Python
* PySpark
* SQL (PostgreSQL & Spark SQL)

### Plataforma & Lakehouse
* Microsoft Fabric
* OneLake (Files & Tables)
* Delta Lake
* Fabric Lakehouse com Schemas (`meta`, `bronze`, `silver`, `gold`)

### Processamento & Orquestração
* Microsoft Fabric Data Pipelines (`Lookup`, `ForEach`, `If Condition`, `Copy Data`, `Append Variable`, `Invoke Pipeline`)
* Microsoft Fabric Spark Notebooks

### Origem de Dados & Ferramentas
* PostgreSQL Serverless (Neon)
* `psycopg` (driver PostgreSQL com batching/pipeline mode)
* `Faker` (geração de dados realistas, não uniformes e incrementais)
* `python-dotenv` e `.env` (isolamento de credenciais)
* `uv` (gerenciador de dependências Python)
* `Ruff` (linter e verificação de qualidade de código)
* `Pytest` (testes unitários, estruturais e PySpark local)
* `fabric-cicd` & `azure-identity` (Deploy Contínuo automatizado no Microsoft Fabric)
* Microsoft Entra ID (App Registration / Service Principal)
* Git, GitHub e **GitHub Actions** (CI/CD completo)

---

# 📂 Estrutura do Projeto

```text
serra-alta-fabric-lakehouse/
├── README.md
├── .env.example
├── .gitignore
├── pyproject.toml                               # Dependências e configuração do Ruff/Pytest
├── uv.lock
│
├── .github/
│   └── workflows/
│       ├── ci.yml                               # Pipeline de CI (Ruff + Pytest no GitHub Actions)
│       └── cd.yml                               # Pipeline de CD (Deploy via fabric-cicd para Prod)
│
├── docs/
│   ├── architecture.md                          # Panorama detalhado da arquitetura e modelagem
│   ├── 01_ingest_watermark_guide.md             # Guia da ingestão incremental via Watermark
│   ├── 02_raw_to_bronze_guide.md                # Guia da camada Bronze particionada
│   ├── 03_bronze_to_silver_guide.md             # Guia da camada Silver (limpeza e MERGE)
│   ├── 04_silver_to_gold_and_orchestrator_guide.md # Guia da camada Gold e do Orquestrador
│   └── 05_cd_fabric_guide.md                    # Guia do Deploy Contínuo (CD) com fabric-cicd
│
├── fabric_workspace/                            # Sincronizado via Fabric Git Integration
│   ├── data_lakehouse.Lakehouse/                # Definição e metadados do Lakehouse
│   ├── notebooks/
│   │   ├── nb_00_get_watermarks.Notebook/       # Lê/inicializa meta.watermark_control
│   │   ├── nb_00_update_watermarks.Notebook/    # Atualiza watermarks via Delta MERGE
│   │   ├── nb_01_raw_to_bronze.Notebook/        # Raw (Parquet) -> Bronze (Delta particionado)
│   │   ├── nb_02_bronze_to_silver.Notebook/     # Bronze -> Silver (limpeza, dedup e MERGE)
│   │   └── nb_03_silver_to_gold.Notebook/       # Silver -> Gold (Star Schema + MERGE incremental)
│   └── pipelines/
│       ├── pl_ingest_postgres_raw.DataPipeline/ # Ingestão metadata-driven com Watermark
│       ├── pl_raw_to_bronze.DataPipeline/       # Orquestra nb_01_raw_to_bronze
│       ├── pl_bronze_to_silver.DataPipeline/    # Orquestra nb_02_bronze_to_silver
│       ├── pl_silver_to_gold.DataPipeline/      # Orquestra nb_03_silver_to_gold
│       └── pl_orchestrator.DataPipeline/        # Pipeline Orquestrador principal
│
├── postgres/
│   ├── sql/
│   │   └── 01_init_schema.sql                   # DDL das 9 tabelas OLTP no Postgres + índices
│   └── seed/
│       ├── generate_data.py                     # Carga histórica inicial e simulação de incrementos
│       └── requirements.txt
│
├── scripts/
│   └── deploy_fabric.py                         # Publicação automatizada via fabric-cicd (CD)
│
└── tests/
    ├── conftest.py                              # Fixture de SparkSession local (local[1])
    ├── test_fabric_workspace.py                 # Integridade JSON/IDs dos Pipelines e Notebooks
    ├── test_seed_generator.py                   # Testes do gerador transacional e regras B2B
    └── test_silver_transformations.py           # Testes PySpark das limpezas da camada Silver
```

---

# 📊 Modelagem Lakehouse (Medallion)

## Origem OLTP (Neon PostgreSQL)
9 tabelas normalizadas (3FN), todas com coluna `updated_at` indexada para extração incremental:
* **Cadastros & Catálogo:** `farms`, `products`, `stores`, `customers`, `subscription_plans`
* **Transacionais & Eventos:** `subscriptions`, `orders`, `order_items`, `payments`

## Camada Raw (`Files/raw/postgres/`)
Landing zone no OneLake (área **Arquivos / Files** do `data_lakehouse`) em formato **Parquet**, particionada por tabela e data de extração no horário de Brasília (`-03:00`). Como o pipeline usa Watermark, na carga inicial todas as 9 tabelas são gravadas; nos dias seguintes, apenas as tabelas que tiveram novos registros ou atualizações recebem arquivos na pasta do dia:

```text
Files/
└── raw/
    └── postgres/
        ├── customers/
        │   ├── ano=2026/mes=12/dia=16/
        │   │   └── customers_20261216_140510.parquet   # Carga inicial
        │   └── ano=2026/mes=12/dia=18/
        │       └── customers_20261218_152812.parquet   # Apenas delta do dia 18
        ├── farms/
        │   └── ano=2026/mes=12/dia=16/
        │       └── farms_20261216_140512.parquet       # Sem mudanças depois -> não gera dia=18
        ├── order_items/
        │   ├── ano=2026/mes=12/dia=16/...
        │   └── ano=2026/mes=12/dia=18/...
        ├── orders/
        │   ├── ano=2026/mes=12/dia=16/...
        │   └── ano=2026/mes=12/dia=18/...
        ├── payments/
        │   ├── ano=2026/mes=12/dia=16/...
        │   └── ano=2026/mes=12/dia=18/...
        ├── products/
        ├── stores/
        ├── subscription_plans/
        └── subscriptions/
```

## Camada Bronze (`bronze.*`)
Tabelas Delta com os dados fiéis à origem + metadados técnicos (`_ingestion_date`, `_ingestion_ts`, `_source_system`, `_source_file`), particionadas por `_ingestion_date`:
* `bronze.farms`, `bronze.products`, `bronze.stores`, `bronze.customers`, `bronze.subscription_plans`, `bronze.subscriptions`, `bronze.orders`, `bronze.order_items`, `bronze.payments`

## Camada Silver (`silver.*`)
Tabelas Delta deduplicadas, padronizadas, tipadas e atualizadas via `MERGE`:
* `silver.farms`, `silver.products`, `silver.stores`, `silver.customers`, `silver.subscription_plans`, `silver.subscriptions`, `silver.orders`, `silver.order_items`, `silver.payments`

## Camada Gold (`gold.*`)
Modelo dimensional (**Star Schema** com múltiplas Fatos compartilhando Dimensões conformadas) atualizado de forma incremental via `MERGE`:

* **Dimensões (`gold.dim_*`):**
  * `gold.dim_date` — Dimensão calendário completa (2022–2027) em português (`date_key` `YYYYMMDD`)
  * `gold.dim_customers` — Clientes com segmento normalizado (`b2c`, `cafeteria_b2b`) e faixa etária
  * `gold.dim_products` — Desnormalização de `products` + `farms` (região, altitude e certificação do grão)
  * `gold.dim_stores` — Lojas físicas e canais digitais (`ecommerce`, `physical_store`, `marketplace`, `b2b_direct`)
  * `gold.dim_plans` — Planos do clube de assinatura
* **Fatos (`gold.fact_*`):**
  * `gold.fact_sales` — Grão: item do pedido (`quantity`, `gross_amount`, `discount_amount`, `net_amount`, `total_cost`, `estimated_margin`, `is_subscription_order`, `is_valid_sale`)
  * `gold.fact_payments` — Grão: transação de pagamento (`payment_amount`, `gateway_fee`, `net_settled_amount`, `installments`, `payment_method`, `payment_status`)
  * `gold.fact_subscriptions` — Grão: assinatura (`mrr_amount`, `status`, `tenure_days`)

---

# 🔄 Pipeline

## 1. Ingestão Incremental Postgres → Raw (`pl_ingest_postgres_raw`)

Pipeline *metadata-driven* no Microsoft Fabric responsável por extrair apenas os registros novos ou alterados desde a última execução:

1. **`nb_00_get_watermarks`:** garante a tabela Delta `meta.watermark_control` no Lakehouse e devolve a lista de tabelas e o último `updated_at` extraído (`last_watermark`).
2. **`ForEach`:** itera sobre as 9 tabelas:
   * **`Lookup_Max_Watermark`:** consulta `MAX(updated_at)` no Neon formatado até microssegundos (`TO_CHAR`).
   * **`If_Has_New_Data`:** pula a tabela se não houver alterações (`new_watermark <= last_watermark`).
   * **`Copy Data` (ramo True):** extrai a janela fechada (`WHERE updated_at > last_watermark AND updated_at <= new_watermark`) e grava em **Parquet** na pasta `Files/raw/postgres/<table>/ano=.../mes=.../dia=.../`.
   * **`Append_Watermark`:** registra em variável de pipeline as tabelas copiadas com sucesso.
3. **`nb_00_update_watermarks`:** atualiza `meta.watermark_control` com um `MERGE` único ao final do loop.

<img width="1231" height="342" alt="Pipeline pl_ingest_postgres_raw" src="https://github.com/user-attachments/assets/45b842d9-002e-4acf-9766-3b2e2a646b0a" />

---

## 2. Raw → Bronze (`nb_01_raw_to_bronze`)

* Lê somente a pasta da data processada (`execution_date`) em `Files/raw/postgres/`, ignorando tabelas sem arquivos novos no dia (`[SKIP]`).
* Adiciona as colunas de auditoria `_ingestion_date`, `_ingestion_ts`, `_source_system` e `_source_file`.
* Grava em `bronze.*` particionado por `_ingestion_date`, utilizando `.option("replaceWhere", "_ingestion_date = DATE '...'")` para garantir **idempotência** em reprocessamentos.

---

## 3. Bronze → Silver (`nb_02_bronze_to_silver`)

* Lê apenas a partição `_ingestion_date = execution_date` (*partition pruning*).
* Deduplica os registros por chave primária usando `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY updated_at DESC, _ingestion_ts DESC)`.
* Aplica regras de qualidade e limpeza:
  * remoção de espaços extras/duplos e normalização de capitalização (`initcap`) em nomes e cidades (restaurando acentuação);
  * padronização de UFs (`"São Paulo"` / `"sp"` → `"SP"`), segmentos (`b2c`, `cafeteria_b2b`), categorias, níveis de torra e certificações;
  * tratamento de nulos em descontos (`COALESCE(discount_amount, 0)`) e canais digitais (`"Digital / Nacional"`);
  * normalização de métodos de pagamento (`"PIX"` → `"pix"`, `"Credit Card"` → `"credit_card"`).
* Executa **`MERGE INTO silver.*`** atualizando apenas registros onde `source.updated_at >= target.updated_at`.

---

## 4. Silver → Gold (`nb_03_silver_to_gold`)

* Mantém um watermark próprio via `_gold_updated_at` em cada tabela Gold, lendo da Silver apenas registros com `_silver_updated_at > MAX(_gold_updated_at)`.
* Captura alterações tanto em tabelas filhas quanto nas tabelas pai relacionadas (ex.: atualização de `order_status` em `silver.orders` reflete automaticamente na `gold.fact_sales` e na `gold.fact_payments`).
* Preserva as *surrogate keys* existentes nas dimensões e gera novas chaves sequenciais para registros novos.
* Atualiza dimensões e fatos de forma incremental via **`MERGE INTO gold.*`**.

---

# ⚙ Orquestração com Microsoft Fabric Data Pipelines

Todo o fluxo é coordenado pelo pipeline **`pl_orchestrator`**, que encadeia os pipelines filhos por dependência de sucesso (*On Completion / Succeeded*):

1. **`pl_ingest_postgres_raw`:** extração incremental do Neon PostgreSQL para `Files/raw/`.
2. **`pl_raw_to_bronze`:** carga particionada e idempotente para `bronze.*` (`nb_01_raw_to_bronze`).
3. **`pl_bronze_to_silver`:** limpeza, deduplicação e `MERGE` em `silver.*` (`nb_02_bronze_to_silver`).
4. **`pl_silver_to_gold`:** atualização incremental do Star Schema em `gold.*` (`nb_03_silver_to_gold`).

<img width="1917" height="852" alt="Pipeline Orquestrador pl_orchestrator" src="https://github.com/user-attachments/assets/ee51d9d6-862e-4783-b6f4-b3e9368ec9e8" />

---

# 🔁 CI/CD Automatizado (GitHub Actions & `fabric-cicd`)

O repositório conta com dois workflows em `.github/workflows/`:

1. **Integração Contínua — [ci.yml](.github/workflows/ci.yml):**
   * Dispara automaticamente em `push` e `Pull Request`.
   * Executa **Ruff** (`ruff check .`) para qualidade de código Python.
   * Executa **Pytest** (12 testes) validando:
     * integridade de todos os JSONs e `.platform` de `fabric_workspace/`;
     * consistência dos `logicalId`s entre `pl_orchestrator`, pipelines filhos e notebooks;
     * regras de negócio do gerador OLTP (`generate_data.py`);
     * funções reais de limpeza e deduplicação da Silver (`nb_02_bronze_to_silver`) usando **PySpark local**.
2. **Deploy Contínuo — [cd.yml](.github/workflows/cd.yml):**
   * Dispara automaticamente em merges na `main` que alterem `fabric_workspace/**` (ou manualmente via `workflow_dispatch`).
   * Autentica via **Service Principal (Microsoft Entra ID)** e executa [scripts/deploy_fabric.py](scripts/deploy_fabric.py) com **`fabric-cicd`**, publicando automaticamente `Lakehouse`, `Notebooks` e `DataPipelines` no workspace de Produção (**`Serra Alta - Prod`**).

---

# ▶ Como Executar

## 1. Preparar o Banco PostgreSQL (Neon)

1. Copie `.env.example` para `.env` e preencha sua `DATABASE_URL`.
2. Crie as 9 tabelas e os índices de watermark:
   ```bash
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f postgres/sql/01_init_schema.sql
   ```
3. Gere a carga histórica inicial (~120 dias de vendas, assinaturas e pagamentos com variações por loja/categoria e sujeiras realistas):
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode initial
   ```
4. Para testar a incrementalidade em qualquer momento, simule um novo dia operacional (novos clientes/pedidos + atualização de status de pedidos antigos):
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode incremental --date 2026-12-18
   ```

## 2. Configurar no Microsoft Fabric

1. Conecte o Workspace ao repositório usando **Fabric Git Integration** apontando para `/fabric_workspace` (para importar automaticamente o `data_lakehouse`, os 5 Notebooks e os 5 Pipelines) — ou siga os guias em `docs/`:
   * [01_ingest_watermark_guide.md](docs/01_ingest_watermark_guide.md)
   * [02_raw_to_bronze_guide.md](docs/02_raw_to_bronze_guide.md)
   * [03_bronze_to_silver_guide.md](docs/03_bronze_to_silver_guide.md)
   * [04_silver_to_gold_and_orchestrator_guide.md](docs/04_silver_to_gold_and_orchestrator_guide.md)
   * [05_cd_fabric_guide.md](docs/05_cd_fabric_guide.md) *(para deploy automático em Produção via GitHub Actions)*
2. Configure as conexões no Fabric (Neon PostgreSQL + `Fabric Data Pipelines` para o orquestrador) e execute o **`pl_orchestrator`**.
3. Valide os indicadores na camada Gold com as consultas SQL de verificação descritas no guia 04.

## 3. Rodar Lint e Testes (CI Local)

```bash
uv sync --dev
uv run ruff check .
uv run pytest
```

---

# 🛡️ Boas Práticas Aplicadas

* **Incrementalidade Ponta a Ponta:** extração por watermark no Postgres, particionamento diário na Bronze e `MERGE INTO` na Silver e na Gold.
* **Idempotência & Janela Fechada:** uso de `replaceWhere` por data na Bronze e comparação `> last_watermark AND <= new_watermark` na origem, evitando duplicações ou perda de dados em reprocessamentos.
* **Orquestração Modular:** separação clara por responsabilidade (`pl_ingest_postgres_raw`, `pl_raw_to_bronze`, `pl_bronze_to_silver`, `pl_silver_to_gold`), permitindo reexecuções isoladas.
* **Segurança de Credenciais:** connection strings isoladas em `.env` (protegido pelo `.gitignore`) com modelo `.env.example` documentado.
* **Organização & GitOps no Fabric:** sincronização nativa do Workspace via **Fabric Git Integration** (versionando Notebooks e JSONs dos Pipelines em `fabric_workspace/`) + fluxo com *feature branches* e *Pull Requests*.
* **Integração Contínua (CI):** workflow em `.github/workflows/ci.yml` executando `ruff` e `pytest` a cada push/PR — validando integridade dos `pipeline-content.json` e `logicalId`s do Fabric, lógica do gerador e transformações Silver em PySpark local.
* **Deploy Contínuo (CD):** workflow em `.github/workflows/cd.yml` utilizando `fabric-cicd` e Service Principal (Microsoft Entra ID) para publicar `Lakehouse`, `Notebooks` e `DataPipelines` automaticamente na promoção para Produção.

---

# 📈 Melhorias Futuras

* Conexão da camada Gold (`gold.fact_*` e `gold.dim_*`) a um **Semantic Model / Power BI** em modo **Direct Lake** para dashboards executivos (Receita, Margem, MRR, Churn e Taxas de Gateway).
* Implementação de **SCD Type 2** na `gold.dim_customers` para rastrear histórico de mudanças de cidade/segmento ao longo do tempo.
* Configuração de alertas automáticos de falha no `pl_orchestrator` (via Outlook/Teams no Fabric Data Pipeline).

---

# 👨‍💻 Autor

**Rian Freires Da Costa Silva**
