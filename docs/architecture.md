# Panorama Geral da Arquitetura e Pipelines

Este documento detalha a estratégia de engenharia de dados do projeto **Serra Alta Coffee Co.** no Microsoft Fabric.

---

## 1. Estratégia de Orquestração e Pipelines

Em vez de construir um único pipeline monolítico, a arquitetura é dividida por responsabilidade e coordenada por um **Pipeline Orquestrador**:

```mermaid
flowchart TB
    ORCH["pl_master_orchestrator<br/>(Orquestrador Principal)"]
    ING["pl_ingest_postgres_raw<br/>(Postgres -> Files/raw)"]
    NB1["nb_01_raw_to_bronze<br/>(Raw -> Delta Bronze)"]
    NB2["nb_02_bronze_to_silver<br/>(Bronze -> Delta Silver)"]
    NB3["nb_03_silver_to_gold<br/>(Silver -> Star Schema Gold)"]

    ORCH --> ING --> NB1 --> NB2 --> NB3
```

### Por que separar assim?
- **Modularidade:** cada etapa tem uma única responsabilidade.
- **Reprocessamento isolado:** se uma regra de negócio falhar na Silver ou Gold, basta re-executar a camada afetada sem precisar extrair tudo do Postgres novamente.
- **Ingestão dinâmica:** um único pipeline (`pl_ingest_postgres_raw`) extrai todas as 9 tabelas do banco sem duplicar pipelines.

---

## 2. Etapa 1 — Ingestão: Postgres (Neon) → Camada Raw (`Files/`)

### Fluxo do Pipeline `pl_ingest_postgres_raw` (Watermark Incremental)

1. **`nb_00_get_watermarks` (Notebook):**
   Garante a existência da tabela Delta `meta.watermark_control` no `data_lakehouse` e retorna a lista das 9 tabelas com o último `updated_at` extraído (`last_watermark`).
2. **`ForEach`:**
   Itera sobre cada tabela retornada pelo Notebook:
   - **`Lookup_Max_Watermark`:** consulta `MAX(updated_at)` no Neon (formatado até microssegundos com `TO_CHAR`).
   - **`If_Has_New_Data`:** só executa a cópia se `new_watermark > last_watermark`.
   - **`Copy_Postgres_To_Raw` (ramo True):** extrai apenas a janela fechada (`WHERE updated_at > last_watermark AND updated_at <= new_watermark`) e grava em **Parquet** na área `Files/`:
     ```text
     Files/raw/postgres/<table_name>/ano=YYYY/mes=MM/dia=DD/<table_name>_YYYYMMDD_HHmmss.parquet
     ```
   - **`Append_Watermark` (ramo True):** registra `table_name` e `new_watermark` na variável do pipeline `var_watermark_updates`.
3. **`nb_00_update_watermarks` (Notebook):**
   Executa `MERGE INTO meta.watermark_control` após o término do `ForEach`, garantindo atualização atômica apenas para as tabelas copiadas com sucesso.

> Veja o guia de implementação completo em [01_ingest_watermark_guide.md](01_ingest_watermark_guide.md).

---

## 3. Etapa 2 — Raw → Bronze (`Tables/bronze.*`)

- **Objetivo:** persistir os dados brutos em formato **Delta Lake** dentro da área `Tables/` do Lakehouse, mantendo o histórico fiel do que chegou na Raw.
- **Particionamento e Incrementalidade:**
  - O Notebook `nb_01_raw_to_bronze` recebe a data de execução (`execution_date`) e lê apenas a pasta do lote correspondente em `Files/raw/postgres/<tabela>/ano=.../mes=.../dia=.../`.
  - Adiciona colunas técnicas de linhagem: `_ingestion_date`, `_ingestion_ts`, `_source_system`, `_source_file`.
  - Grava em `bronze.<tabela>` **particionada por `_ingestion_date`**.
  - Utiliza **`replaceWhere`** na partição do dia processado para garantir **idempotência** (reprocessar o mesmo dia não gera duplicatas).

---

## 4. Etapa 3 — Bronze → Silver (`Tables/silver.*`)

- **Objetivo:** padronizar, limpar, tipar e deduplicar os dados, garantindo uma base confiável para consumo analítico.
- **Processamento Incremental:**
  - Lê apenas a partição `_ingestion_date = execution_date` da camada Bronze (*partition pruning*).
  - Deduplica mantendo a versão mais recente de cada registro pela chave primária ordenada por `updated_at DESC`.
  - Aplica **`MERGE` (Upsert)** nas tabelas `silver.<tabela>` para inserir registros novos e atualizar registros que mudaram de status na origem (ex.: pedidos `pending → paid → shipped → delivered`).

### Problemas intencionais na origem que a Silver trata:
- **`customers`:** nomes com espaços extras/duplos e caixa mista, e-mails em maiúsculo ou com espaços, `state` misturando UF e nome por extenso (`"SP"` vs `"São Paulo"`), `city` sem acento ou em maiúsculo, `customer_segment` com variações (`"b2c"`, `"B2C"`, `" b2c "`).
- **`farms` & `products`:** variações em `certification`, `category` e `roast_level`.
- **`order_items`:** `discount_amount` alternando entre `0.00` e `NULL` (tratado com `COALESCE`).
- **`payments`:** `payment_method` com variações de escrita (`"pix"` vs `"PIX"`, `"credit_card"` vs `"Credit Card"`) e múltiplos pagamentos por pedido (retentativas após recusa).

---

## 5. Etapa 4 — Silver → Gold (`Tables/gold.*`)

Modelagem dimensional em **Star Schema** (com múltiplas Fatos compartilhando Dimensões conformadas) atualizada de forma **incremental via `MERGE`** (lendo apenas alterações da Silver com `_silver_updated_at > MAX(_gold_updated_at)` e preservando *surrogate keys* existentes), otimizada para **Power BI Direct Lake**:

```mermaid
flowchart LR
    DIM_P["dim_products<br/>(products + farms)"]
    DIM_C["dim_customers"]
    DIM_S["dim_stores"]
    DIM_PL["dim_plans"]
    DIM_D["dim_date"]

    F_SAL["fact_sales<br/>(grão: item do pedido)"]
    F_PAY["fact_payments<br/>(grão: transação)"]
    F_SUB["fact_subscriptions<br/>(grão: assinatura)"]

    DIM_P --> F_SAL
    DIM_C --> F_SAL
    DIM_S --> F_SAL
    DIM_D --> F_SAL

    DIM_C --> F_PAY
    DIM_S --> F_PAY
    DIM_D --> F_PAY

    DIM_C --> F_SUB
    DIM_PL --> F_SUB
    DIM_D --> F_SUB
```

### Tabelas da Camada Gold

**Dimensões (`gold.dim_*`):**
- `gold.dim_products` — Desnormaliza `silver.products` + `silver.farms` (trazendo fazenda, região produtora, altitude e certificação direto na dimensão).
- `gold.dim_customers` — Cadastro limpo com segmento padronizado e faixa etária.
- `gold.dim_stores` — Lojas físicas e canais digitais (`ecommerce`, `physical_store`, `marketplace`, `b2b_direct`).
- `gold.dim_plans` — Planos do clube de assinatura.
- `gold.dim_date` — Dimensão calendário gerada via Spark.

**Fatos (`gold.fact_*`):**
- `gold.fact_sales` — Grão: 1 linha por `order_item_id`. Métricas: `quantity`, `gross_amount`, `discount_amount`, `net_amount`, `unit_cost`, `estimated_margin`, flag `is_subscription_order`.
- `gold.fact_payments` — Grão: 1 linha por `payment_id`. Métricas: `paid_amount`, `gateway_fee`, `net_settled_amount`, `installments`, `payment_method`, `payment_status`.
- `gold.fact_subscriptions` — Grão: 1 linha por `subscription_id`. Métricas: `mrr_amount`, `status`, `tenure_days`.

---

## 6. Origem OLTP (Neon PostgreSQL — 9 Tabelas)

1. `farms` — Fazendas fornecedoras de café especial.
2. `products` — Catálogo (grãos 250g, grãos 1kg, cápsulas e acessórios).
3. `stores` — Lojas físicas e canais de venda.
4. `customers` — Clientes B2C e cafeterias B2B.
5. `subscription_plans` — Planos do clube de assinatura.
6. `subscriptions` — Assinaturas ativas, pausadas e canceladas.
7. `orders` — Pedidos avulsos e recorrentes.
8. `order_items` — Itens e descontos aplicados por pedido.
9. `payments` — Transações, parcelas, taxas de gateway e retentativas.
