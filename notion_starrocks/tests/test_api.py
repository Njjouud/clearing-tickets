"""End-to-end API tests against a real StarRocks.

Uses database `notion_workspace_test` (override with NS_TEST_DB_NAME) and skips
when StarRocks is not reachable at NS_DB_HOST:NS_DB_PORT.

    pytest notion_starrocks/tests -q
"""
import os
import uuid

import pytest

os.environ["NS_DB_NAME"] = os.environ.get("NS_TEST_DB_NAME", "notion_workspace_test")
os.environ.setdefault("NS_CHUNK_KB", "64")          # small chunks: exercise multi-chunk files
os.environ.setdefault("NS_CHUNKS_PER_INSERT", "3")

pymysql = pytest.importorskip("pymysql")
from fastapi.testclient import TestClient  # noqa: E402

from notion_starrocks import config  # noqa: E402


def _reachable() -> bool:
    try:
        pymysql.connect(host=config.DB_HOST, port=config.DB_PORT, user=config.DB_USER,
                        password=config.DB_PASSWORD, connect_timeout=3).close()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _reachable(), reason="StarRocks not reachable")


@pytest.fixture(scope="module")
def client():
    conn = pymysql.connect(host=config.DB_HOST, port=config.DB_PORT, user=config.DB_USER,
                           password=config.DB_PASSWORD)
    with conn.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS `{config.DB_NAME}` FORCE")
    conn.close()
    from notion_starrocks.app import app

    with TestClient(app) as c:
        yield c


def test_health(client):
    assert client.get("/api/health").json()["ok"] is True


def test_page_lifecycle(client):
    root = client.post("/api/pages", json={"title": "Projects", "icon": "📁"}).json()
    child = client.post("/api/pages", json={"title": "Q4 plan", "parent_id": root["id"]}).json()
    assert child["parent_id"] == root["id"]

    titles = {p["title"] for p in client.get("/api/pages").json()}
    assert {"Projects", "Q4 plan"} <= titles

    p = client.patch(f"/api/pages/{root['id']}", json={"title": "All projects", "is_favorite": True}).json()
    assert p["title"] == "All projects" and p["is_favorite"] is True

    # cannot move a page into its own child
    r = client.patch(f"/api/pages/{root['id']}", json={"parent_id": child["id"]})
    assert r.status_code == 400

    # trash takes the sub-page too; restore brings both back
    client.delete(f"/api/pages/{root['id']}")
    live = {p["id"] for p in client.get("/api/pages").json()}
    assert root["id"] not in live and child["id"] not in live
    trash = {p["id"] for p in client.get("/api/pages?trash=true").json()}
    assert {root["id"], child["id"]} <= trash
    client.post(f"/api/pages/{root['id']}/restore")
    live = {p["id"] for p in client.get("/api/pages").json()}
    assert {root["id"], child["id"]} <= live

    # delete forever
    client.delete(f"/api/pages/{root['id']}?forever=true")
    assert client.get(f"/api/pages/{child['id']}").status_code == 404


def test_blocks_save_reorder_delete_and_search(client):
    page = client.post("/api/pages", json={"title": "Notes"}).json()
    a, b, c = (uuid.uuid4().hex for _ in range(3))
    blocks = [
        {"id": a, "type": "h1", "text": "Meeting <b>notes</b>"},
        {"id": b, "type": "todo", "text": "Ship the StarRocks workspace", "checked": True},
        {"id": c, "type": "table", "rows": [["Name", "Owner"], ["Zebra-unique-cell", "Ana"]]},
        {"id": uuid.uuid4().hex, "type": "code", "text": "SELECT 'it''s' AS x; -- back\\slash %s", "language": "sql"},
    ]
    r = client.put(f"/api/pages/{page['id']}/blocks", json={"blocks": blocks})
    assert r.status_code == 200, r.text
    got = client.get(f"/api/pages/{page['id']}").json()["blocks"]
    assert [x["type"] for x in got] == ["h1", "todo", "table", "code"]
    assert got[1]["checked"] is True
    assert got[3]["text"] == blocks[3]["text"]  # quotes, backslashes and %s round-trip

    # reorder and drop one block
    r = client.put(f"/api/pages/{page['id']}/blocks", json={"blocks": [blocks[2], blocks[0]]})
    got = client.get(f"/api/pages/{page['id']}").json()["blocks"]
    assert [x["id"] for x in got] == [c, a]

    hits = client.get("/api/search", params={"q": "zebra-unique"}).json()
    assert [h["page"]["id"] for h in hits] == [page["id"]]
    assert "Zebra-unique-cell" in hits[0]["snippet"]
    # LIKE wildcards in the query are matched literally (the %s code block was removed)
    assert client.get("/api/search", params={"q": "%"}).json() == []

    md = client.get(f"/api/pages/{page['id']}/export.md").text
    assert "| Name | Owner |" in md and "## Meeting **notes**" in md


def test_file_upload_roundtrip(client):
    page = client.post("/api/pages", json={"title": "Docs"}).json()
    data = os.urandom(200 * 1024 + 123)  # several 64 KB chunks, several INSERT batches
    r = client.post("/api/files", data={"page_id": page["id"]},
                    files={"file": ("report final.bin", data, "application/octet-stream")})
    assert r.status_code == 201, r.text
    meta = r.json()
    assert meta["size"] == len(data) and meta["chunk_count"] == 4

    body = client.get(f"/api/files/{meta['id']}")
    assert body.content == data
    assert "report%20final.bin" in body.headers["content-disposition"]

    listed = client.get("/api/files", params={"page_id": page["id"]}).json()
    assert [f["id"] for f in listed] == [meta["id"]]
    assert client.get("/api/search", params={"q": "report final"}).json()[0]["page"]["id"] == page["id"]

    empty = client.post("/api/files", files={"file": ("empty.txt", b"", "text/plain")}).json()
    assert client.get(f"/api/files/{empty['id']}").content == b""

    # deleting the page forever removes its files
    client.delete(f"/api/pages/{page['id']}?forever=true")
    assert client.get(f"/api/files/{meta['id']}").status_code == 404


def test_html_upload_is_sandboxed(client):
    meta = client.post("/api/files", files={"file": ("x.html", b"<script>alert(1)</script>", "text/html")}).json()
    r = client.get(f"/api/files/{meta['id']}")
    assert r.headers.get("content-security-policy") == "sandbox"
