"""FastAPI server for the Notion-style workspace backed by StarRocks.

Run from the repository root:
    uvicorn notion_starrocks.app:app --reload
then open http://127.0.0.1:8000
"""
from __future__ import annotations

import contextlib
import logging
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import config, db, store

log = logging.getLogger("notion_starrocks")
STATIC = Path(__file__).parent / "static"


@contextlib.asynccontextmanager
async def lifespan(_: FastAPI):
    db.init_schema()
    yield
    db.pool.close_all()


app = FastAPI(title="Notion-style workspace on StarRocks", lifespan=lifespan)


class PageIn(BaseModel):
    parent_id: str | None = None
    title: str = ""
    icon: str | None = None
    blocks: list[dict[str, Any]] | None = None


class PagePatch(BaseModel):
    title: str | None = None
    icon: str | None = None
    cover: str | None = None
    is_favorite: bool | None = None
    position: float | None = None
    parent_id: str | None = Field(default=None)


class BlocksIn(BaseModel):
    blocks: list[dict[str, Any]]


def _404(what: str = "page"):
    raise HTTPException(status_code=404, detail=f"{what} not found")


@app.get("/api/health")
def health():
    db.query_one("SELECT 1 AS ok")
    return {"ok": True, "workspace": config.WORKSPACE_NAME}


@app.get("/api/pages")
def pages(trash: bool = False):
    all_pages = store.list_pages(include_deleted=trash)
    if trash:
        return [p for p in all_pages if p["is_deleted"]]
    return all_pages


@app.post("/api/pages", status_code=201)
def create_page(body: PageIn):
    try:
        return store.create_page(body.parent_id, body.title, body.icon, body.blocks)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/pages/{page_id}")
def get_page(page_id: str):
    page = store.get_page(page_id) or _404()
    return {**page, "blocks": store.get_blocks(page_id)}


@app.patch("/api/pages/{page_id}")
def patch_page(page_id: str, body: PagePatch):
    fields = body.model_dump(exclude_unset=True)
    try:
        return store.update_page(page_id, fields) or _404()
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.put("/api/pages/{page_id}/blocks")
def put_blocks(page_id: str, body: BlocksIn):
    store.get_page(page_id) or _404()
    try:
        count = store.save_blocks(page_id, body.blocks)
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"saved": count, "blocks": store.get_blocks(page_id)}


@app.delete("/api/pages/{page_id}")
def delete_page(page_id: str, forever: bool = False):
    ok = store.delete_page_forever(page_id) if forever else store.trash_page(page_id)
    return {"ok": ok or _404()}


@app.post("/api/pages/{page_id}/restore")
def restore_page(page_id: str):
    return store.restore_page(page_id) or _404()


@app.delete("/api/trash")
def empty_trash():
    return {"deleted": store.empty_trash()}


@app.get("/api/pages/{page_id}/export.md", response_class=PlainTextResponse)
def export_page(page_id: str):
    md = store.export_markdown(page_id)
    if md is None:
        _404()
    page = store.get_page(page_id)
    name = quote(((page or {}).get("title") or "Untitled") + ".md")
    return PlainTextResponse(md, headers={"Content-Disposition": f"attachment; filename*=UTF-8''{name}"})


@app.get("/api/search")
def search(q: str = ""):
    return store.search(q)


@app.get("/api/files")
def files(page_id: str | None = None):
    return store.list_files(page_id)


@app.post("/api/files", status_code=201)
async def upload(file: UploadFile = File(...), page_id: str | None = Form(None)):
    data = await file.read()
    try:
        return store.save_file(page_id or None, file.filename or "file", file.content_type or "", data)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/files/{file_id}")
def download(file_id: str, download: bool = False):
    meta = store.get_file(file_id) or _404("file")
    disposition = "attachment" if download else "inline"
    headers = {
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(meta['name'] or 'file')}",
        "Content-Length": str(meta["size"]),
        "Cache-Control": "private, max-age=31536000, immutable",
        "X-Content-Type-Options": "nosniff",
    }
    mime = meta["mime"] or "application/octet-stream"
    # Never let an uploaded HTML/SVG run as a page on this origin.
    if not download and ("html" in mime or "svg" in mime or "javascript" in mime or "xml" in mime):
        headers["Content-Security-Policy"] = "sandbox"
    return StreamingResponse(store.iter_file_bytes(file_id, meta["chunk_count"] or 0),
                             media_type=mime, headers=headers)


@app.delete("/api/files/{file_id}")
def remove_file(file_id: str):
    return {"ok": store.delete_file(file_id) or _404("file")}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
