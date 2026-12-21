# Guia Passo a Passo — CD (Deploy Contínuo) para o Microsoft Fabric

Este guia mostra como configurar o **CD** com **GitHub Actions + `fabric-cicd`** para publicar automaticamente o `data_lakehouse`, os 5 Notebooks e os 5 Pipelines da pasta `fabric_workspace/` para um Workspace de Produção no Microsoft Fabric.

---

## 1. Pré-requisitos no Microsoft Entra ID (gratuito)

1. Acesse [entra.microsoft.com](https://entra.microsoft.com) → **Entra ID → Registros de aplicativo → + Novo registro**.
2. Crie o app `sp-fabric-serra-alta` (locatário único).
3. Anote da tela **Visão geral**:
   - `AZURE_CLIENT_ID` (*ID do aplicativo*)
   - `AZURE_TENANT_ID` (*ID do diretório*)
4. Em **Certificados e segredos → + Novo segredo do cliente**, gere um segredo e copie o **Valor** (`AZURE_CLIENT_SECRET`).

---

## 2. Liberar Service Principal no Portal de Administração do Fabric

1. No Microsoft Fabric: **engrenagem ⚙️ → Portal de administração → Configurações de locatário**.
2. Role até **Configurações de desenvolvedor** (*Developer settings*).
3. Habilite **"As entidades de serviço podem chamar APIs públicas do Fabric"** (*Service principals can call Fabric public APIs*) e clique em **Aplicar**.

---

## 3. Criar o Workspace de Produção (`Serra Alta - Prod`)

1. No Fabric, crie um novo Workspace chamado **`Serra Alta - Prod`**.
2. Abra **Configurações de workspace → Tipo de workspace** e vincule-o à sua capacidade **Avaliação (Trial)** ou Fabric *(obrigatório para publicar Lakehouse/Notebooks via API)*.
3. Abra o **`Serra Alta - Prod`** → **Gerenciar acesso** → **+ Adicionar pessoas ou grupos**.
4. Pesquise por **`sp-fabric-serra-alta`** e atribua a função **Membro** (*Member*) ou **Colaborador** (*Contributor*).
5. Copie **apenas o GUID do Workspace** na URL do navegador (`.../groups/`**`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`**`/list` — sem `https://` nem `/list`).

> **Obrigatório para Pipelines com conexões (`pl_ingest_postgres_raw` e `pl_orchestrator`):** em **engrenagem ⚙️ (ou `...`) → Gerenciar conexões e gateways → Gerenciar usuários**, compartilhe as 3 conexões (Neon PostgreSQL, Lakehouse e `conn_fabric_pipelines`) com o `sp-fabric-serra-alta` (função *Usuário* / *Share*).

---

## 4. Cadastrar os Secrets no GitHub

No seu repositório do GitHub → **Settings → Secrets and variables → Actions → New repository secret**, cadastre os 4 segredos:

- `AZURE_TENANT_ID`
- `AZURE_CLIENT_ID`
- `AZURE_CLIENT_SECRET`
- `FABRIC_WORKSPACE_ID` *(ID do workspace `Serra Alta - Prod`)*

---

## 5. Como o Deploy Roda

- Automaticamente a cada `push` ou *Pull Request* mergeado na `main` que altere `fabric_workspace/**`, `scripts/deploy_fabric.py` ou `.github/workflows/cd.yml`.
- Ou manualmente na aba **Actions → CD - Deploy to Microsoft Fabric → Run workflow**.

O workflow executa [scripts/deploy_fabric.py](../scripts/deploy_fabric.py) utilizando **`fabric-cicd`** (`FabricWorkspace` + `publish_all_items`) para publicar `Lakehouse`, `Notebook` e `DataPipeline`.
