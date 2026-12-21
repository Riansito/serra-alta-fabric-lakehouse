"""Deploy Microsoft Fabric workspace artifacts from Git to a target Fabric workspace."""

from __future__ import annotations

import os
from pathlib import Path

from azure.identity import ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items


def get_required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def main() -> None:
    tenant_id = get_required_env("AZURE_TENANT_ID")
    client_id = get_required_env("AZURE_CLIENT_ID")
    client_secret = get_required_env("AZURE_CLIENT_SECRET")
    workspace_id = get_required_env("FABRIC_WORKSPACE_ID")
    environment = os.environ.get("FABRIC_ENVIRONMENT", "PROD").strip() or "PROD"

    repo_root = Path(__file__).resolve().parent.parent
    workspace_dir = repo_root / "fabric_workspace"

    if not workspace_dir.exists():
        raise FileNotFoundError(f"Fabric workspace directory not found: {workspace_dir}")

    credential = ClientSecretCredential(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )

    target_workspace = FabricWorkspace(
        workspace_id=workspace_id,
        repository_directory=str(workspace_dir),
        environment=environment,
        item_type_in_scope=["Lakehouse", "Notebook", "DataPipeline"],
        token_credential=credential,
    )

    print(f"Publishing Fabric items from {workspace_dir} to workspace {workspace_id} ({environment})...")
    publish_all_items(target_workspace)
    print("Fabric CD deployment completed successfully.")


if __name__ == "__main__":
    main()
