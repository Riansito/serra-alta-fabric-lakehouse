# Guia Passo a Passo — Raw → Bronze (`nb_01_raw_to_bronze`)

Este guia explica como criar, configurar e testar a camada **Bronze** no Microsoft Fabric usando o Notebook [nb_01_raw_to_bronze](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_01_raw_to_bronze.Notebook/notebook-content.py).

---

## O que a camada Bronze faz neste projeto

1. **Lê somente o lote da data informada (`execution_date`):**
   Busca em `Files/raw/postgres/<tabela>/ano=YYYY/mes=MM/dia=DD/`.
   Se uma tabela não teve alteração naquele dia (foi pulada pelo Watermark na Raw), o Notebook dá `[SKIP]` e segue normalmente para as próximas.
2. **Mantém fidelidade aos dados brutos:**
   Nenhuma regra de negócio ou limpeza é aplicada aqui — o objetivo da Bronze é ser o histórico fiel do que veio da origem.
3. **Adiciona metadados técnicos de auditoria:**
   - `_ingestion_date` *(DATE — coluna usada para particionamento)*
   - `_ingestion_ts` *(TIMESTAMP da carga)*
   - `_source_system` *(`"neon_postgres"`)*
   - `_source_file` *(caminho exato do `.parquet` lido)*
4. **Grava em Delta particionado + idempotente (`replaceWhere`):**
   - Cria as tabelas dentro do schema **`bronze`** no `data_lakehouse` (ex.: `bronze.orders`, `bronze.customers`).
   - Particiona por `_ingestion_date`.
   - Nas execuções seguintes, usa `.option("replaceWhere", "_ingestion_date = DATE '...'")` para substituir **apenas** a partição do dia processado — garantindo que reprocessar a mesma data nunca gere linhas duplicadas.

---

## Como criar e testar no Microsoft Fabric

1. No seu Workspace do Fabric, clique em **+ Novo item → Notebook**.
2. Renomeie para **`nb_01_raw_to_bronze`**.
3. No painel esquerdo (**Lakehouses → Add**), conecte o **`data_lakehouse`**.
4. Cole o código de [nb_01_raw_to_bronze](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_01_raw_to_bronze.Notebook/notebook-content.py) nas células do Notebook.
5. **Marque a célula de parâmetro:**
   - Na primeira célula (`execution_date = ""`), clique nos **`...`** no canto direito → **Alternar célula de parâmetro** (*Toggle parameter cell*).
6. **Qual data usar no primeiro teste?**
   - Se os arquivos que você ingeriu da Raw estão na pasta de **ontem** (`ano=2026/mes=12/dia=16`), mude temporariamente para:
     ```python
     execution_date = "2026-12-16"
     ```
     *(ou passe esse valor pelo Pipeline depois).*
   - Se você rodar o pipeline `pl_ingest_postgres_raw` **hoje** (`2026-12-17`) primeiro, pode deixar `execution_date = ""` que ele pega automaticamente a data de hoje no fuso `-03:00`.
7. Clique em **Executar tudo** (*Run all*).

---

## Como validar o resultado

Abra o **`data_lakehouse` → `Tabelas` → `bronze`** e confira:
- As 9 tabelas Delta apareceram (`bronze.customers`, `bronze.farms`, `bronze.order_items`, `bronze.orders`, `bronze.payments`, `bronze.products`, `bronze.stores`, `bronze.subscription_plans`, `bronze.subscriptions`).
- Você pode rodar um SQL rápido no SQL Analytics Endpoint ou em uma célula do Notebook para checar as partições e a idempotência:
  ```sql
  SELECT _ingestion_date, COUNT(*) AS qtd
  FROM bronze.orders
  GROUP BY _ingestion_date
  ORDER BY _ingestion_date;
  ```
- **Teste de idempotência:** se você rodar o `nb_01_raw_to_bronze` **duas vezes seguidas** para o mesmo `execution_date`, a contagem de linhas continua exatamente igual (nada é duplicado!).
