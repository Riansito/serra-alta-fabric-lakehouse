# Guia Passo a Passo — Bronze → Silver (`nb_02_bronze_to_silver`)

Este guia explica como criar e executar a camada **Silver** no Microsoft Fabric usando o Notebook [nb_02_bronze_to_silver](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_02_bronze_to_silver.Notebook/notebook-content.py).

---

## O que a camada Silver faz neste projeto

1. **Leitura Incremental (Partition Pruning):**
   Lê **somente** a partição `_ingestion_date = execution_date` de cada tabela `bronze.*`, sem reprocessar o histórico antigo.
2. **Deduplicação:**
   Usa `ROW_NUMBER()` particionado pela chave primária e ordenado por `updated_at DESC, _ingestion_ts DESC` para garantir exatamente 1 registro mais recente por ID antes do `MERGE`.
3. **Limpeza e Padronização Realista:**
   - `customers`: remove espaços extras/duplos e corrige capitalização de `full_name` (`initcap`), padroniza `email` em minúsculas (`has_email`), normaliza `city` (com acentuação) e converte estados por extenso/minúsculas para UF (`"São Paulo"` / `"sp"` → `"SP"`), além de unificar `customer_segment` (`b2c` e `cafeteria_b2b`).
   - `farms` e `products`: padroniza `certification` (`"Sem Certificação"`, `"Orgânico"`), `category` (`"Grãos"`, `"Cápsulas"`, `"Acessórios"`) e `roast_level` (`"Clara"`, `"Média"`, `"Escura"`, `"N/A"`).
   - `stores`: preenche `city`/`state` nulos de canais digitais (`"Digital / Nacional"` / `"BR"`).
   - `order_items`: aplica `COALESCE(discount_amount, 0)` e calcula `gross_amount` e `net_amount`.
   - `payments`: normaliza `payment_method` (`"PIX"` → `"pix"`, `"Credit Card"` → `"credit_card"`).
4. **Upsert Incremental (`MERGE INTO`):**
   - Na 1ª execução, cria as tabelas em `silver.*`.
   - Nas execuções seguintes, faz `MERGE` pela chave primária atualizando apenas se `source.updated_at >= target.updated_at` e inserindo registros novos.

---

## Como criar e testar no Microsoft Fabric

1. No seu Workspace do Fabric, crie um Notebook chamado **`nb_02_bronze_to_silver`** e conecte o **`data_lakehouse`**.
2. Cole o código de [nb_02_bronze_to_silver](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_02_bronze_to_silver.Notebook/notebook-content.py).
3. Na primeira célula (`execution_date = ""`), clique nos **`...`** → **Alternar célula de parâmetro** (*Toggle parameter cell*).
4. **Qual data informar no teste:**
   - Use a mesma data da partição que você carregou na Bronze (por exemplo, `"2026-12-16"` ou `"2026-12-17"`).
   - Se não lembrar qual data está na Bronze, rode numa célula temporária:
     ```sql
     %%sql
     SELECT DISTINCT _ingestion_date FROM bronze.orders ORDER BY _ingestion_date
     ```
5. Clique em **Executar tudo** (*Run all*).

---

## Como validar a limpeza na Silver

Rode no SQL Analytics Endpoint ou em uma célula `%%sql` do Notebook:

```sql
-- Conferir limpeza de clientes (nomes, cidades, UFs e segmentos padronizados)
SELECT customer_id, full_name, email, city, state, customer_segment
FROM silver.customers
LIMIT 10;

-- Conferir padronização de métodos de pagamento
SELECT payment_method, payment_status, COUNT(*) AS qtd
FROM silver.payments
GROUP BY payment_method, payment_status
ORDER BY qtd DESC;

-- Conferir se não restou nenhum discount_amount nulo
SELECT COUNT(*) AS nulos
FROM silver.order_items
WHERE discount_amount IS NULL;
```

*(Opcional: você também pode criar o pipeline **`pl_bronze_to_silver`** chamando o Notebook `nb_02_bronze_to_silver`, seguindo o mesmo padrão de `pl_raw_to_bronze`.)*
