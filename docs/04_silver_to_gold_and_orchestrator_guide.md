# Guia Passo a Passo — Silver → Gold e Pipeline Orquestrador

Este guia fecha o fluxo ponta a ponta do projeto **Serra Alta Coffee Co.**:
1. Criação e validação da camada **Gold incremental (`MERGE`)** (**Star Schema** com 5 Dimensões + 3 Fatos).
2. Montagem do **`pl_orchestrator`** para rodar todo o fluxo em sequência.
3. Teste prático da **carga incremental ponta a ponta** simulando um novo dia no Neon.

> **Como a Gold funciona de forma incremental:**
> Cada tabela Gold mantém a coluna `_gold_updated_at`. Nas execuções seguintes, o `nb_03_silver_to_gold` lê da `silver` apenas registros alterados após o último `_gold_updated_at` (incluindo tabelas pai/filho impactadas, como pedidos que mudaram de status), preserva as *surrogate keys* existentes, gera novas keys sequenciais para novos registros e aplica **`MERGE INTO`** na Gold.

---

## Parte 1 — Criar e Testar o Notebook `nb_03_silver_to_gold`

1. No seu Workspace do Fabric, crie o Notebook **`nb_03_silver_to_gold`** e vincule o **`data_lakehouse`**.
2. Cole o código de [nb_03_silver_to_gold](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_03_silver_to_gold.Notebook/notebook-content.py).
3. Na primeira célula (`execution_date = ""`), clique nos **`...`** → **Alternar célula de parâmetro** (*Toggle parameter cell*).
4. Clique em **Executar tudo** (*Run all*).

### O que você vai ver em `data_lakehouse → Tabelas → gold`
- **Dimensões:**
  - `gold.dim_date` *(calendário 2022–2027 em português)*
  - `gold.dim_customers` *(clientes com faixa etária e segmento)*
  - `gold.dim_products` *(desnormalização de `products` + `farms`)*
  - `gold.dim_stores` *(lojas físicas e canais digitais)*
  - `gold.dim_plans` *(planos do clube de assinatura)*
- **Fatos (Dimensões Conformadas):**
  - `gold.fact_sales` *(grão: item do pedido)*
  - `gold.fact_payments` *(grão: transação de pagamento)*
  - `gold.fact_subscriptions` *(grão: assinatura)*

### Consultas SQL para validar as métricas de negócio na Gold

```sql
-- 1. Receita líquida e margem estimada por canal/loja (vendas válidas)
SELECT
    s.store_name,
    s.channel,
    COUNT(DISTINCT f.order_id) AS pedidos,
    SUM(f.net_amount)          AS receita_liquida,
    SUM(f.estimated_margin)    AS margem_estimada
FROM gold.fact_sales f
JOIN gold.dim_stores s ON f.store_key = s.store_key
WHERE f.is_valid_sale = true
GROUP BY s.store_name, s.channel
ORDER BY receita_liquida DESC;

-- 2. MRR ativo e assinaturas por plano
SELECT
    p.plan_name,
    COUNT(*)                                           AS total_assinaturas,
    SUM(CASE WHEN f.status = 'active' THEN 1 ELSE 0 END) AS ativas,
    SUM(f.mrr_amount)                                  AS mrr_ativo
FROM gold.fact_subscriptions f
JOIN gold.dim_plans p ON f.plan_key = p.plan_key
GROUP BY p.plan_name
ORDER BY mrr_ativo DESC;

-- 3. Receita liquidada vs taxas de gateway por método de pagamento
SELECT
    payment_method,
    payment_status,
    COUNT(*)                AS transacoes,
    SUM(payment_amount)     AS valor_bruto,
    SUM(gateway_fee)        AS taxas_gateway,
    SUM(net_settled_amount) AS valor_liquido
FROM gold.fact_payments
GROUP BY payment_method, payment_status
ORDER BY valor_bruto DESC;
```

---

## Parte 2 — Montar o Pipeline Orquestrador (`pl_orchestrator`)

Crie um novo Data Pipeline chamado **`pl_orchestrator`** conectando as 4 etapas em sequência (setinha verde entre cada uma):

```text
[ Invocar pipeline: pl_ingest_postgres_raw ]
                    │
                    ▼
[ Notebook: nb_01_raw_to_bronze ]  (execution_date = data de hoje -03:00)
                    │
                    ▼
[ Notebook: nb_02_bronze_to_silver ] (execution_date = data de hoje -03:00)
                    │
                    ▼
[ Notebook: nb_03_silver_to_gold ]   (execution_date = data de hoje -03:00)
```

> **Dica:** Para garantir que todas as etapas do dia usem exatamente a mesma data no fuso de Brasília (`-03:00`), preencha o parâmetro base `execution_date` de cada Notebook no orquestrador usando **Adicionar conteúdo dinâmico**:
> ```text
> @formatDateTime(addHours(utcNow(), -3), 'yyyy-MM-dd')
> ```
> *(Se preferir chamar os pipelines filhos `pl_raw_to_bronze`, `pl_bronze_to_silver` e `pl_silver_to_gold` com `Invocar pipeline`, basta criar um parâmetro `execution_date` em cada pipeline filho e repassar para o Notebook dele.)*

---

## Parte 3 — Teste Completo de Incrementalidade Ponta a Ponta

1. Rode localmente no terminal o gerador no modo incremental para simular novas vendas, novos clientes e avanços de status no Neon:
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode incremental --date 2026-12-18
   ```
2. Execute o **`pl_orchestrator`** no Fabric.
3. Confira na saída:
   - `pl_ingest_postgres_raw` vai copiar **apenas** as tabelas que receberam alterações (`customers`, `orders`, `order_items`, `payments`) para a pasta de hoje na `Files/raw/`;
   - `nb_01_raw_to_bronze` vai gravar somente a partição nova de hoje na Bronze (dando `[SKIP]` nas tabelas estáticas como `farms` e `stores`);
   - `nb_02_bronze_to_silver` vai aplicar `MERGE` atualizando os pedidos antigos que mudaram de status e inserindo os novos;
   - `nb_03_silver_to_gold` vai atualizar as Dimensões e Fatos prontos para o **Power BI (Direct Lake)**.
