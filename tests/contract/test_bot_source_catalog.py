import json
from pathlib import Path

import pytest

from backend.models.admin import BotSourceMeta
from backend.utils.bot_sources.registry import BOT_SOURCES

ROOT = Path(__file__).resolve().parents[2]
CATALOG_PATH = ROOT / "catalog_data" / "bot_sources.json"
CLOUD_OPENAPI_PATH = ROOT / "frontend" / "lib" / "cloud-engine" / "cloud-openapi.json"
BACKEND_OPENAPI_PATH = ROOT / "frontend" / "openapi.json"


def _enum(schema: dict, property_schema: dict) -> list[str]:
    node = property_schema
    if "anyOf" in node:
        node = next(option for option in node["anyOf"] if option.get("type") != "null")
    if "$ref" in node:
        node = schema["components"]["schemas"][node["$ref"].rsplit("/", 1)[-1]]
    return node["enum"]


@pytest.mark.no_postgres
def test_bot_source_catalog_drives_python_and_cloud_openapi() -> None:
    catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    sources = catalog["sources"]
    schema = json.loads(CLOUD_OPENAPI_PATH.read_text(encoding="utf-8"))
    bot_source = schema["components"]["schemas"]["BotSource"]["properties"]
    backend_schema = json.loads(BACKEND_OPENAPI_PATH.read_text(encoding="utf-8"))
    backend_bot_source = backend_schema["components"]["schemas"]["BotSourceMeta"]["properties"]

    assert BOT_SOURCES == sources
    assert bot_source["id"]["enum"] == [source["id"] for source in sources]
    assert bot_source["name"]["enum"] == [source["name"] for source in sources]
    assert bot_source["url"]["enum"] == [source["url"] for source in sources]
    assert bot_source["type"]["enum"] == sorted({source["type"] for source in sources})
    assert bot_source["category"]["enum"] == sorted({source["category"] for source in sources if "category" in source})
    assert _enum(backend_schema, backend_bot_source["id"]) == [source["id"] for source in sources]
    assert _enum(backend_schema, backend_bot_source["name"]) == [source["name"] for source in sources]
    assert _enum(backend_schema, backend_bot_source["url"]) == [source["url"] for source in sources]
    assert _enum(backend_schema, backend_bot_source["type"]) == sorted({source["type"] for source in sources})
    assert _enum(backend_schema, backend_bot_source["category"]) == sorted(
        {source["category"] for source in sources if "category" in source}
    )
    assert [
        BotSourceMeta.model_validate(
            {
                **source,
                "last_updated": None,
                "entry_count": None,
            }
        ).model_dump()
        for source in sources
    ] == [
        {
            **source,
            "category": source.get("category"),
            "last_updated": None,
            "entry_count": None,
        }
        for source in sources
    ]
