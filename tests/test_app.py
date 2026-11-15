"""Tests for the application factory and public HTTP contracts."""

from fastapi.testclient import TestClient

from llm_eval.main import create_app


def test_health() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["content-type"] == "application/json"


def test_docs() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/docs")

    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "/openapi.json" in response.text


def test_openapi_health_contract() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/openapi.json")

    assert response.status_code == 200
    schema = response.json()
    response_schema = schema["paths"]["/health"]["get"]["responses"]["200"]
    assert response_schema["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/HealthResponse"
    }
    model = schema["components"]["schemas"]["HealthResponse"]
    assert "status" in model["required"]
    assert model["properties"]["status"]["const"] == "ok"


def test_factory_instances_are_independent() -> None:
    first = create_app()
    second = create_app()
    first.state.marker = "first"

    assert first is not second
    assert not hasattr(second.state, "marker")
