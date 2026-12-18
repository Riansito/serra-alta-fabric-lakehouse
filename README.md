# Serra Alta Coffee Co. — Lakehouse Medallion no Microsoft Fabric

Projeto de Engenharia de Dados ponta a ponta simulando a plataforma analítica da **Serra Alta Coffee Co.** (torrefação de cafés especiais *omnichannel* com lojas físicas, e-commerce, marketplace, vendas B2B e clube de assinaturas).

O objetivo é extrair dados de um banco transacional **PostgreSQL (Neon)** para um **Lakehouse no Microsoft Fabric**, estruturando a jornada completa nas camadas **Raw → Bronze → Silver → Gold** com carga incremental, particionamento por data, tratamento de qualidade de dados e modelagem dimensional (*Star Schema*) pronta para **Power BI Direct Lake**.

---

## Panorama da Arquitetura

```mermaid
flowchart LR
    PG[("Neon PostgreSQL<br/>(9 tabelas 3FN)")] -->|"pl_ingest_postgres_raw<br/>(Watermark Incremental)"| RAW["OneLake Files/raw/<br/>(Parquet por ano/mês/dia)"]
    RAW -->|"Notebook 01<br/>Append / replaceWhere"| BRONZE[("Tables: bronze.*<br/>Delta particionada por data")]
    BRONZE -->|"Notebook 02<br/>Limpeza + Dedup + MERGE"| SILVER[("Tables: silver.*<br/>Dados confiáveis e tipados")]
    SILVER -->|"Notebook 03<br/>Star Schema + MERGE"| GOLD[("Tables: gold.*<br/>Fatos & Dimensões")]
    GOLD --> PBI["Power BI<br/>(Direct Lake)"]
```

---

## Camadas do Lakehouse

| Camada | Local no Fabric | Formato | Estratégia principal |
| :--- | :--- | :--- | :--- |
| **Raw** | `Files/raw/postgres/` | Parquet | Landing zone organizada por tabela e data (`ano=YYYY/mes=MM/dia=DD`) |
| **Bronze** | `Tables` (`bronze.*`) | Delta Lake | Histórico fiel com metadados técnicos, carga incremental e particionada por `_ingestion_date` |
| **Silver** | `Tables` (`silver.*`) | Delta Lake | Padronização de textos/UFs, tratamento de nulos, deduplicação e `MERGE` (upsert) |
| **Gold** | `Tables` (`gold.*`) | Delta Lake | Modelo dimensional (*Star Schema*) atualizado via `MERGE` incremental com múltiplas Fatos e Dimensões conformadas |

---

## Estrutura do Repositório

```text
serra-alta-fabric-lakehouse/
├── README.md
├── .env.example
├── .gitignore
├── docs/
│   ├── architecture.md              # Panorama detalhado dos pipelines, tabelas e regras
│   ├── 01_ingest_watermark_guide.md # Passo a passo do pipeline de ingestão incremental
│   ├── 02_raw_to_bronze_guide.md    # Passo a passo da camada Bronze particionada
│   ├── 03_bronze_to_silver_guide.md # Passo a passo da camada Silver (limpeza e MERGE)
│   └── 04_silver_to_gold_and_orchestrator_guide.md # Star Schema Gold e Orquestrador
├── fabric/
│   └── notebooks/
│       ├── nb_00_get_watermarks.py    # Lê/inicializa meta.watermark_control
│       ├── nb_00_update_watermarks.py # Atualiza watermarks via Delta MERGE
│       ├── nb_01_raw_to_bronze.py     # Raw (Parquet) -> Bronze (Delta particionado)
│       ├── nb_02_bronze_to_silver.py  # Bronze -> Silver (limpeza, dedup e MERGE)
│       └── nb_03_silver_to_gold.py    # Silver -> Gold (Star Schema + MERGE incremental)
└── postgres/
    ├── sql/
    │   └── 01_init_schema.sql    # DDL das 9 tabelas OLTP no Postgres + índices
    └── seed/
        ├── generate_data.py      # Gerador realista (carga inicial + incrementos diários)
        └── requirements.txt
```

---

## Documentação Detalhada

- [docs/architecture.md](docs/architecture.md) — Estratégia completa de orquestração, ingestão, particionamento, tratamento na Silver e modelagem Star Schema da Gold.
- [docs/01_ingest_watermark_guide.md](docs/01_ingest_watermark_guide.md) — Guia passo a passo da ingestão incremental via Watermark no Microsoft Fabric.
- [docs/02_raw_to_bronze_guide.md](docs/02_raw_to_bronze_guide.md) — Guia passo a passo da camada Bronze particionada e idempotente.
- [docs/03_bronze_to_silver_guide.md](docs/03_bronze_to_silver_guide.md) — Guia passo a passo da camada Silver (limpeza, padronização e `MERGE` incremental).
- [docs/04_silver_to_gold_and_orchestrator_guide.md](docs/04_silver_to_gold_and_orchestrator_guide.md) — Guia passo a passo da camada Gold (*Star Schema* incremental) e do `pl_master_orchestrator`.

---

## Como gerar / simular dados no Postgres

1. Configure a variável `DATABASE_URL` no `.env` a partir do `.env.example`.
2. Aplique o schema inicial:
   ```bash
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f postgres/sql/01_init_schema.sql
   ```
3. Rode a carga histórica inicial:
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode initial

   ```
4. Simule um novo dia operacional (novos pedidos, novos clientes e mudanças de status) para testar a incrementalidade:
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode incremental --date 2026-12-16
   ```
foto dos pipelines no orquestrador todos prontos= <img width="1917" height="852" alt="image" src="https://github.com/user-attachments/assets/ee51d9d6-862e-4783-b6f4-b3e9368ec9e8" />
foto so do pipeline do postgres pra o raw posi ele eh o mais complexo o ja qeu os outros so são notebooks= <img width="1231" height="342" alt="image" src="https://github.com/user-attachments/assets/45b842d9-002e-4acf-9766-3b2e2a646b0a" />
