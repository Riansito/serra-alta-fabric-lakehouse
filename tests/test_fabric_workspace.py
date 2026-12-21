"""Structural and referential integrity tests for Microsoft Fabric workspace artifacts."""

from __future__ import annotations

import ast
import json
from pathlib import Path

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "fabric_workspace"


def _load_platform_items() -> dict[str, dict]:
    items: dict[str, dict] = {}
    for platform_file in WORKSPACE_DIR.rglob(".platform"):
        data = json.loads(platform_file.read_text(encoding="utf-8"))
        logical_id = data["config"]["logicalId"]
        assert logical_id not in items, f"Duplicate logicalId detected: {logical_id}"
        items[logical_id] = {
            "type": data["metadata"]["type"],
            "displayName": data["metadata"]["displayName"],
            "path": platform_file.parent,
        }
    return items


def _collect_activities(activities: list[dict]) -> list[dict]:
    found: list[dict] = []
    for act in activities:
        found.append(act)
        props = act.get("typeProperties", {})
        for nested_key in ("activities", "ifTrueActivities", "ifFalseActivities"):
            if nested_key in props:
                found.extend(_collect_activities(props[nested_key]))
    return found


def test_all_fabric_json_files_are_valid() -> None:
    json_files = list(WORKSPACE_DIR.rglob("*.json")) + list(WORKSPACE_DIR.rglob(".platform"))
    assert json_files, "Expected Fabric JSON/.platform files under fabric_workspace/"
    for jf in json_files:
        parsed = json.loads(jf.read_text(encoding="utf-8"))
        assert isinstance(parsed, (dict, list)), f"Expected JSON object or array in {jf}"


def test_expected_fabric_items_exist() -> None:
    items = _load_platform_items()
    by_name = {info["displayName"]: info["type"] for info in items.values()}

    expected_notebooks = {
        "nb_00_get_watermarks",
        "nb_00_update_watermarks",
        "nb_01_raw_to_bronze",
        "nb_02_bronze_to_silver",
        "nb_03_silver_to_gold",
    }
    expected_pipelines = {
        "pl_ingest_postgres_raw",
        "pl_raw_to_bronze",
        "pl_bronze_to_silver",
        "pl_silver_to_gold",
        "pl_orchestrator",
    }

    for nb in expected_notebooks:
        assert by_name.get(nb) == "Notebook", f"Missing or wrong type for notebook {nb}"
    for pl in expected_pipelines:
        assert by_name.get(pl) == "DataPipeline", f"Missing or wrong type for pipeline {pl}"
    assert by_name.get("data_lakehouse") == "Lakehouse"


def test_pipeline_references_match_real_notebooks_and_pipelines() -> None:
    items = _load_platform_items()
    notebook_ids = {lid for lid, info in items.items() if info["type"] == "Notebook"}
    pipeline_ids = {lid for lid, info in items.items() if info["type"] == "DataPipeline"}

    for lid, info in items.items():
        if info["type"] != "DataPipeline":
            continue
        content_file = info["path"] / "pipeline-content.json"
        content = json.loads(content_file.read_text(encoding="utf-8"))
        all_acts = _collect_activities(content["properties"]["activities"])

        for act in all_acts:
            act_type = act.get("type")
            props = act.get("typeProperties", {})
            if act_type == "TridentNotebook":
                target_nb = props.get("notebookId")
                assert target_nb in notebook_ids, (
                    f"Pipeline {info['displayName']} ({lid}) references unknown notebookId {target_nb}"
                )
            elif act_type == "InvokePipeline":
                target_pl = props.get("pipelineId")
                assert target_pl in pipeline_ids, (
                    f"Pipeline {info['displayName']} ({lid}) references unknown pipelineId {target_pl}"
                )


def test_orchestrator_chains_medallion_stages_in_order() -> None:
    orch_file = WORKSPACE_DIR / "pipelines" / "pl_orchestrator.DataPipeline" / "pipeline-content.json"
    content = json.loads(orch_file.read_text(encoding="utf-8"))
    activities = {act["name"]: act for act in content["properties"]["activities"]}

    assert set(activities.keys()) == {
        "pl_ingest_postgres_raw",
        "pl_raw_to_bronze",
        "pl_bronze_to_silver",
        "pl_silver_to_gold",
    }
    assert activities["pl_ingest_postgres_raw"]["dependsOn"] == []
    assert activities["pl_raw_to_bronze"]["dependsOn"][0]["activity"] == "pl_ingest_postgres_raw"
    assert activities["pl_bronze_to_silver"]["dependsOn"][0]["activity"] == "pl_raw_to_bronze"
    assert activities["pl_silver_to_gold"]["dependsOn"][0]["activity"] == "pl_bronze_to_silver"


def test_notebooks_are_valid_python_syntax() -> None:
    nb_files = list((WORKSPACE_DIR / "notebooks").glob("*.Notebook/notebook-content.py"))
    assert len(nb_files) == 5
    for nb_file in nb_files:
        source = nb_file.read_text(encoding="utf-8")
        assert source.startswith("# Fabric notebook source"), f"Missing Fabric header in {nb_file}"
        ast.parse(source, filename=str(nb_file))
