# Guia Passo a Passo — Ingestão Incremental com Watermark (`pl_ingest_postgres_raw`)

Este guia mostra como evoluir o pipeline `pl_ingest_postgres_raw` da **v1 (carga full)** para a **v2 (carga incremental com Watermark)** no Microsoft Fabric, usando o schema `meta` dentro do `data_lakehouse`.

---

## Visão Geral do Fluxo v2

```text
[ nb_00_get_watermarks ]
         │
         ▼
[ ForEach_Tables ]  (itera nas 9 tabelas)
   ├── Lookup_Max_Watermark   (consulta MAX(updated_at) no Neon)
   └── If_Has_New_Data        (só copia se new_watermark > last_watermark)
         └── True:
               ├── Copy_Postgres_To_Raw   (WHERE updated_at > last AND <= new)
               └── Append_Watermark       (salva novo watermark na variável)
         │
         ▼
[ nb_00_update_watermarks ]   (grava os novos watermarks em meta.watermark_control)
```

---

## Parte 1 — Criar os 2 Notebooks no Fabric

1. No seu Workspace do Fabric, crie um Notebook chamado **`nb_00_get_watermarks`**:
   - Conecte o Lakehouse **`data_lakehouse`** no painel esquerdo (*Lakehouses → Add*).
   - Cole o código de [nb_00_get_watermarks](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_00_get_watermarks.Notebook/notebook-content.py).
   - Rode o Notebook **uma vez manualmente** para criar o schema `meta` e a tabela `meta.watermark_control` (com as 9 tabelas iniciando em `1900-01-01 00:00:00.000000`).

2. Crie um segundo Notebook chamado **`nb_00_update_watermarks`**:
   - Conecte o Lakehouse **`data_lakehouse`** nele também.
   - Cole o código de [nb_00_update_watermarks](../fabric_workspace/Projeto%20Serra%20Alta%20Fabric%20Lakehouse/nb_00_update_watermarks.Notebook/notebook-content.py).
   - **Passo obrigatório:** na célula que tem `updates_json = "[]"`, clique nos **`...`** no canto da célula e marque **Toggle parameter cell** (*Alternar célula de parâmetro*).

---

## Parte 2 — Ajustar o Pipeline `pl_ingest_postgres_raw`

### 1. Criar uma variável no Pipeline
- Clique em qualquer área vazia do canvas do pipeline (fora das atividades).
- Vá na aba **Variables** (Variáveis) lá embaixo e clique em **+ New**:
  - **Name:** `var_watermark_updates`
  - **Type:** `Array` (Matriz)
  - **Default value:** `[]`

### 2. Trocar o `Lookup_Tables` pelo Notebook `nb_00_get_watermarks`
- Remova (ou substitua) o `Lookup_Tables` antigo.
- Adicione a atividade **Notebook** na tela principal:
  - **Name:** `nb_00_get_watermarks`
  - **Settings → Notebook:** selecione `nb_00_get_watermarks`
- Conecte a setinha verde dele no seu **`ForEach`**.
- No **`ForEach` → Settings → Items**, atualize a expressão para:
  ```text
  @json(activity('nb_00_get_watermarks').output.result.exitValue)
  ```

### 3. Configurar o interior do `ForEach`
Entre no `ForEach` (lápis **Edit**):

1. **Adicione um `Lookup` (Pesquisar)** chamado **`Lookup_Max_Watermark`**:
   - **Connection:** sua conexão do Neon PostgreSQL
   - **Use query:** `Query`
   - **First row only:** **MARCADO** *(desta vez queremos só 1 linha com o máximo!)*
   - **Query** (Add dynamic content):
     ```text
     SELECT TO_CHAR(
         COALESCE(MAX(@{item().watermark_col}), TIMESTAMP '1900-01-01 00:00:00'),
         'YYYY-MM-DD HH24:MI:SS.US'
     ) AS new_watermark
     FROM public.@{item().table_name}
     ```

2. **Adicione um `If Condition` (Condição If)** chamado **`If_Has_New_Data`**, ligado na setinha verde do `Lookup_Max_Watermark`:
   - **Activities → Expression** (Add dynamic content):
     ```text
     @greater(activity('Lookup_Max_Watermark').output.firstRow.new_watermark, item().last_watermark)
     ```
   - Clique no lápis do ramo **True** do `If_Has_New_Data`:
     - Mova (ou recrie) o seu **`Copy data`** (`Copy_Postgres_To_Raw`) aqui dentro:
       - **Source → Query** (Add dynamic content):
         ```text
         SELECT *
         FROM public.@{item().table_name}
         WHERE @{item().watermark_col} > TIMESTAMP '@{item().last_watermark}'
           AND @{item().watermark_col} <= TIMESTAMP '@{activity('Lookup_Max_Watermark').output.firstRow.new_watermark}'
         ```
       - **Destination:** mantém exatamente igual ao que já funcionou (`Files/raw/postgres/@{item().table_name}/ano=.../mes=.../dia=.../` em Parquet)!
     - Adicione a atividade **`Append variable`** (Acrescentar variável) chamada **`Append_Watermark`**, ligada na setinha verde do `Copy_Postgres_To_Raw`:
       - **Settings → Name:** `var_watermark_updates`
       - **Value** (Add dynamic content):
         ```text
         @json(concat('{"table_name":"', item().table_name, '","new_watermark":"', activity('Lookup_Max_Watermark').output.firstRow.new_watermark, '"}'))
         ```

### 4. Atualizar os Watermarks no final do Pipeline
- Volte para a tela principal do pipeline (fora do `ForEach`).
- Adicione a atividade **Notebook** chamada **`nb_00_update_watermarks`**, ligada na setinha verde do **`ForEach`**:
  - **Settings → Notebook:** selecione `nb_00_update_watermarks`
  - **Base parameters → + New:**
    - **Name:** `updates_json`
    - **Type:** `String`
    - **Value** (Add dynamic content): `@string(variables('var_watermark_updates'))`

---

## Parte 3 — Como testar a incrementalidade

1. *(Opcional)* Se quiser limpar o teste v1 de hoje, apague a pasta `Files/raw` antes da 1ª execução da v2.
2. **1ª execução:** vai baixar toda a carga histórica inicial e gravar os `last_watermark` reais de cada tabela em `meta.watermark_control`.
3. **2ª execução (sem mexer no Neon):** `If_Has_New_Data` dará `False` para todas as tabelas e **nenhum arquivo extra será gerado**.
4. **3ª execução (após simular um novo dia no Neon):** rode localmente:
   ```bash
   uv run --with "psycopg[binary]" --with faker --with python-dotenv python3 postgres/seed/generate_data.py --mode incremental --date 2026-12-16
   ```
   Ao rodar o pipeline de novo, ele vai copiar **apenas** os registros novos/atualizados!
