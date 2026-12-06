"""Workspace storage on StarRocks: pages, blocks, files."""
from __future__ import annotations

import base64
import hashlib
import html
import json
import re
import uuid
from typing import Any, Iterator

from . import config
from .db import execute, insert_rows, lit, lit_list, like_pattern, now, query, query_one

PAGE_COLS = "id, parent_id, title, icon, cover, position, is_favorite, is_deleted, deleted_at, created_at, updated_at"
FILE_COLS = "id, page_id, name, mime, size, chunk_count, sha256, is_deleted, created_at"

_TAG_RE = re.compile(r"<[^>]+>")


def new_id() -> str:
    return uuid.uuid4().hex


def _valid_id(value: str | None) -> bool:
    return bool(value) and bool(re.fullmatch(r"[0-9a-f]{32}", value))


def _page_out(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("is_favorite", "is_deleted"):
        out[key] = bool(out.get(key))
    for key in ("created_at", "updated_at", "deleted_at"):
        if out.get(key) is not None:
            out[key] = out[key].isoformat() + "Z"
    return out


# ── pages ────────────────────────────────────────────────────────────────

def list_pages(include_deleted: bool = False) -> list[dict[str, Any]]:
    where = "" if include_deleted else "WHERE is_deleted = FALSE OR is_deleted IS NULL"
    rows = query(f"SELECT {PAGE_COLS} FROM ns_pages {where} ORDER BY position, created_at")
    return [_page_out(r) for r in rows]


def get_page(page_id: str) -> dict[str, Any] | None:
    if not _valid_id(page_id):
        return None
    row = query_one(f"SELECT {PAGE_COLS} FROM ns_pages WHERE id = {lit(page_id)}")
    return _page_out(row) if row else None


def create_page(parent_id: str | None = None, title: str = "", icon: str | None = None,
                blocks: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    if parent_id and not get_page(parent_id):
        raise ValueError("parent page not found")
    pos_row = query_one(
        "SELECT MAX(position) AS p FROM ns_pages WHERE "
        + (f"parent_id = {lit(parent_id)}" if parent_id else "parent_id IS NULL")
    )
    position = float((pos_row or {}).get("p") or 0) + 1024.0
    ts = now()
    pid = new_id()
    insert_rows(
        "ns_pages",
        ["id", "parent_id", "title", "icon", "cover", "position", "is_favorite",
         "is_deleted", "deleted_at", "created_at", "updated_at"],
        [[pid, parent_id, title, icon, None, position, False, False, None, ts, ts]],
    )
    if blocks:
        save_blocks(pid, blocks)
    return get_page(pid)  # type: ignore[return-value]


_UPDATABLE = {"title": str, "icon": str, "cover": str, "is_favorite": bool, "position": float}


def update_page(page_id: str, fields: dict[str, Any]) -> dict[str, Any] | None:
    page = get_page(page_id)
    if not page:
        return None
    sets = []
    for key, kind in _UPDATABLE.items():
        if key in fields:
            val = fields[key]
            sets.append(f"{key} = {lit(None if val is None else kind(val))}")
    if "parent_id" in fields:
        parent = fields["parent_id"] or None
        if parent:
            if parent == page_id or parent in descendant_ids(page_id):
                raise ValueError("a page cannot be moved inside itself")
            if not get_page(parent):
                raise ValueError("parent page not found")
        sets.append(f"parent_id = {lit(parent)}")
    if not sets:
        return page
    sets.append(f"updated_at = {lit(now())}")
    execute(f"UPDATE ns_pages SET {', '.join(sets)} WHERE id = {lit(page_id)}")
    return get_page(page_id)


def descendant_ids(page_id: str) -> list[str]:
    rows = query("SELECT id, parent_id FROM ns_pages")
    children: dict[str | None, list[str]] = {}
    for r in rows:
        children.setdefault(r["parent_id"], []).append(r["id"])
    out, stack = [], list(children.get(page_id, []))
    while stack:
        pid = stack.pop()
        out.append(pid)
        stack.extend(children.get(pid, []))
    return out


def trash_page(page_id: str) -> bool:
    if not get_page(page_id):
        return False
    ids = [page_id] + descendant_ids(page_id)
    ts = now()
    execute(
        f"UPDATE ns_pages SET is_deleted = TRUE, deleted_at = {lit(ts)}, updated_at = {lit(ts)} "
        f"WHERE id IN {lit_list(ids)}"
    )
    return True


def restore_page(page_id: str) -> dict[str, Any] | None:
    page = get_page(page_id)
    if not page:
        return None
    ids = [page_id] + descendant_ids(page_id)
    fields = "is_deleted = FALSE, deleted_at = NULL, updated_at = " + lit(now())
    parent = get_page(page["parent_id"]) if page["parent_id"] else None
    if page["parent_id"] and (not parent or parent["is_deleted"]):
        # The parent is gone or still in the trash: bring the page back at top level.
        execute(f"UPDATE ns_pages SET parent_id = NULL WHERE id = {lit(page_id)}")
    execute(f"UPDATE ns_pages SET {fields} WHERE id IN {lit_list(ids)}")
    return get_page(page_id)


def delete_page_forever(page_id: str) -> bool:
    if not get_page(page_id):
        return False
    ids = lit_list([page_id] + descendant_ids(page_id))
    file_ids = [r["id"] for r in query(f"SELECT id FROM ns_files WHERE page_id IN {ids}")]
    if file_ids:
        execute(f"DELETE FROM ns_file_chunks WHERE file_id IN {lit_list(file_ids)}")
        execute(f"DELETE FROM ns_files WHERE id IN {lit_list(file_ids)}")
    execute(f"DELETE FROM ns_blocks WHERE page_id IN {ids}")
    execute(f"DELETE FROM ns_pages WHERE id IN {ids}")
    return True


def empty_trash() -> int:
    trashed = query("SELECT id, parent_id FROM ns_pages WHERE is_deleted = TRUE")
    trashed_ids = {r["id"] for r in trashed}
    roots = [r["id"] for r in trashed if r["parent_id"] not in trashed_ids]
    for pid in roots:
        delete_page_forever(pid)
    return len(trashed_ids)


# ── blocks ───────────────────────────────────────────────────────────────

def _plain_text(block: dict[str, Any]) -> str:
    """Text of a block for search: its text plus any table cells / captions."""
    parts: list[str] = []

    def walk(val: Any) -> None:
        if isinstance(val, str):
            parts.append(html.unescape(_TAG_RE.sub(" ", val)))
        elif isinstance(val, list):
            for v in val:
                walk(v)
        elif isinstance(val, dict):
            for k, v in val.items():
                if k in ("text", "rows", "caption", "name", "title", "body"):
                    walk(v)

    walk(block)
    text = re.sub(r"\s+", " ", " ".join(parts)).strip()
    return text[:20000]


def get_blocks(page_id: str) -> list[dict[str, Any]]:
    rows = query(
        f"SELECT id, type, content FROM ns_blocks WHERE page_id = {lit(page_id)} ORDER BY position"
    )
    out = []
    for r in rows:
        try:
            block = json.loads(r["content"] or "{}")
        except ValueError:
            block = {}
        block["id"] = r["id"]
        block["type"] = r["type"]
        out.append(block)
    return out


def save_blocks(page_id: str, blocks: list[dict[str, Any]]) -> int:
    """Replace a page's blocks with `blocks` (upsert all, then drop the rest)."""
    ts = now()
    rows, ids = [], []
    for i, b in enumerate(blocks):
        bid = b.get("id") if _valid_id(b.get("id")) else new_id()
        if bid in ids:
            bid = new_id()
        ids.append(bid)
        btype = str(b.get("type") or "paragraph")[:32]
        body = {k: v for k, v in b.items() if k not in ("id", "type")}
        content = json.dumps(body, ensure_ascii=False)
        if len(content.encode("utf-8")) > 1_000_000:
            raise ValueError(f"block {i + 1} is larger than 1 MB")
        rows.append([page_id, bid, i, btype, content, _plain_text(body), ts, ts])
    if rows:
        insert_rows(
            "ns_blocks",
            ["page_id", "id", "position", "type", "content", "plain_text", "created_at", "updated_at"],
            rows,
        )
        execute(f"DELETE FROM ns_blocks WHERE page_id = {lit(page_id)} AND id NOT IN {lit_list(ids)}")
    else:
        execute(f"DELETE FROM ns_blocks WHERE page_id = {lit(page_id)}")
    execute(f"UPDATE ns_pages SET updated_at = {lit(ts)} WHERE id = {lit(page_id)}")
    return len(rows)


# ── search ───────────────────────────────────────────────────────────────

def search(q: str, limit: int = 30) -> list[dict[str, Any]]:
    q = q.strip()
    if not q:
        return []
    pat = lit(like_pattern(q.lower()))
    live = "(p.is_deleted = FALSE OR p.is_deleted IS NULL)"
    by_title = query(
        f"SELECT {PAGE_COLS} FROM ns_pages p WHERE {live} AND LOWER(p.title) LIKE {pat} "
        f"ORDER BY p.updated_at DESC LIMIT {int(limit)}"
    )
    by_body = query(
        f"SELECT b.page_id, b.plain_text FROM ns_blocks b JOIN ns_pages p ON p.id = b.page_id "
        f"WHERE {live} AND LOWER(b.plain_text) LIKE {pat} LIMIT {int(limit) * 4}"
    )
    by_file = query(
        f"SELECT f.page_id, f.name FROM ns_files f JOIN ns_pages p ON p.id = f.page_id "
        f"WHERE {live} AND (f.is_deleted = FALSE OR f.is_deleted IS NULL) "
        f"AND LOWER(f.name) LIKE {pat} LIMIT {int(limit)}"
    )
    results: dict[str, dict[str, Any]] = {}
    for r in by_title:
        results[r["id"]] = {"page": _page_out(r), "snippet": ""}
    pending = {}
    for r in by_body + by_file:
        text = r.get("plain_text") or ("File: " + (r.get("name") or ""))
        pending.setdefault(r["page_id"], text)
    for pid, text in pending.items():
        if pid in results:
            results[pid]["snippet"] = results[pid]["snippet"] or _snippet(text, q)
            continue
        page = get_page(pid)
        if page:
            results[pid] = {"page": page, "snippet": _snippet(text, q)}
    return list(results.values())[:limit]


def _snippet(text: str, q: str, width: int = 80) -> str:
    i = text.lower().find(q.lower())
    if i < 0:
        return text[: width * 2]
    start = max(0, i - width)
    return ("…" if start else "") + text[start : i + len(q) + width] + ("…" if i + len(q) + width < len(text) else "")


# ── files ────────────────────────────────────────────────────────────────

def _file_out(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    out["is_deleted"] = bool(out.get("is_deleted"))
    if out.get("created_at") is not None:
        out["created_at"] = out["created_at"].isoformat() + "Z"
    out["url"] = f"/api/files/{out['id']}"
    return out


def save_file(page_id: str | None, name: str, mime: str, data: bytes) -> dict[str, Any]:
    if page_id and not get_page(page_id):
        raise ValueError("page not found")
    if len(data) > config.MAX_UPLOAD_BYTES:
        raise ValueError(f"file is larger than {config.MAX_UPLOAD_BYTES // (1024 * 1024)} MB")
    fid = new_id()
    size = config.CHUNK_BYTES
    chunks = [data[i : i + size] for i in range(0, len(data), size)] or [b""]
    rows = [[fid, idx, base64.b64encode(c).decode("ascii")] for idx, c in enumerate(chunks)]
    # Write the chunks first, then the metadata row, so a file is only listed
    # once its contents are fully stored.
    insert_rows("ns_file_chunks", ["file_id", "chunk_index", "data"], rows, batch=config.CHUNKS_PER_INSERT)
    insert_rows(
        "ns_files",
        ["id", "page_id", "name", "mime", "size", "chunk_count", "sha256", "is_deleted", "created_at"],
        [[fid, page_id, name[:1024], (mime or "application/octet-stream")[:255], len(data),
          len(chunks), hashlib.sha256(data).hexdigest(), False, now()]],
    )
    return get_file(fid)  # type: ignore[return-value]


def get_file(file_id: str) -> dict[str, Any] | None:
    if not _valid_id(file_id):
        return None
    row = query_one(f"SELECT {FILE_COLS} FROM ns_files WHERE id = {lit(file_id)}")
    return _file_out(row) if row else None


def list_files(page_id: str | None = None) -> list[dict[str, Any]]:
    where = "(f.is_deleted = FALSE OR f.is_deleted IS NULL) AND (p.is_deleted = FALSE OR p.is_deleted IS NULL OR f.page_id IS NULL)"
    if page_id:
        where += f" AND f.page_id = {lit(page_id)}"
    rows = query(
        f"SELECT f.id, f.page_id, f.name, f.mime, f.size, f.chunk_count, f.sha256, f.is_deleted, "
        f"f.created_at, p.title AS page_title, p.icon AS page_icon "
        f"FROM ns_files f LEFT JOIN ns_pages p ON p.id = f.page_id WHERE {where} "
        f"ORDER BY f.created_at DESC"
    )
    return [_file_out(r) for r in rows]


def iter_file_bytes(file_id: str, chunk_count: int) -> Iterator[bytes]:
    """Stream a file's bytes, reading a few chunks per query."""
    step = max(1, config.CHUNKS_PER_INSERT)
    for start in range(0, chunk_count, step):
        rows = query(
            f"SELECT chunk_index, data FROM ns_file_chunks WHERE file_id = {lit(file_id)} "
            f"AND chunk_index >= {start} AND chunk_index < {start + step} ORDER BY chunk_index"
        )
        for r in rows:
            yield base64.b64decode(r["data"] or "")


def delete_file(file_id: str) -> bool:
    if not get_file(file_id):
        return False
    execute(f"DELETE FROM ns_file_chunks WHERE file_id = {lit(file_id)}")
    execute(f"DELETE FROM ns_files WHERE id = {lit(file_id)}")
    return True


# ── export ───────────────────────────────────────────────────────────────

def _md_inline(text: str) -> str:
    text = re.sub(r"<(b|strong)>(.*?)</\1>", r"**\2**", text or "", flags=re.S)
    text = re.sub(r"<(i|em)>(.*?)</\1>", r"*\2*", text, flags=re.S)
    text = re.sub(r"<s>(.*?)</s>", r"~~\1~~", text, flags=re.S)
    text = re.sub(r"<code>(.*?)</code>", r"`\1`", text, flags=re.S)
    text = re.sub(r'<a [^>]*href="([^"]*)"[^>]*>(.*?)</a>', r"[\2](\1)", text, flags=re.S)
    text = re.sub(r"<br\s*/?>", "\n", text)
    return html.unescape(_TAG_RE.sub("", text))


def export_markdown(page_id: str) -> str | None:
    page = get_page(page_id)
    if not page:
        return None
    lines = [f"# {(page['icon'] + ' ') if page['icon'] else ''}{page['title'] or 'Untitled'}", ""]
    num = 0
    for b in get_blocks(page_id):
        t, text = b["type"], _md_inline(b.get("text", ""))
        num = num + 1 if t == "numbered" else 0
        if t in ("h1", "h2", "h3"):
            lines.append("#" * (int(t[1]) + 1) + " " + text)
        elif t == "bullet":
            lines.append("- " + text)
        elif t == "numbered":
            lines.append(f"{num}. " + text)
        elif t == "todo":
            lines.append(("- [x] " if b.get("checked") else "- [ ] ") + text)
        elif t == "quote":
            lines.append("> " + text)
        elif t == "callout":
            lines.append(f"> {b.get('icon') or '💡'} " + text)
        elif t == "toggle":
            lines += [f"<details><summary>{text}</summary>", "", _md_inline(b.get("body", "")), "", "</details>"]
        elif t == "code":
            lines += ["```" + (b.get("language") or ""), html.unescape(_TAG_RE.sub("", b.get("text", ""))), "```"]
        elif t == "divider":
            lines.append("---")
        elif t == "image":
            lines.append(f"![{b.get('caption') or b.get('name') or ''}](/api/files/{b.get('file_id')})")
        elif t == "file":
            lines.append(f"[📎 {b.get('name') or 'file'}](/api/files/{b.get('file_id')})")
        elif t == "page":
            child = get_page(b.get("page_id") or "")
            lines.append(f"📄 {child['title'] if child else 'Missing page'}")
        elif t == "table":
            rows = b.get("rows") or []
            if rows:
                cells = lambda r: "| " + " | ".join(_md_inline(c).replace("|", "\\|") for c in r) + " |"
                lines += [cells(rows[0]), "|" + " --- |" * len(rows[0])] + [cells(r) for r in rows[1:]]
        else:
            lines.append(text)
        lines.append("")
    return "\n".join(lines)
