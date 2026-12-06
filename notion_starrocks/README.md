# Notion-style workspace on StarRocks

A small Notion-like app: nested pages, a block editor and file uploads. Every
page, block and file (including the file bytes) is stored in StarRocks.

![A page in the editor](screenshot.png)

A walkthrough video is in [`demo.mp4`](demo.mp4).

## Features

- **Pages**: nested to any depth in the sidebar; drag a page onto another to
  move it inside, or onto the Pages area to move it to the top level. Pages
  have an emoji icon and a cover, and can be favorited, duplicated, moved to
  trash, restored, or deleted permanently.
- **Block editor**: text, headings 1 to 3, bulleted, numbered and to-do
  lists (Tab indents), toggles, quotes, callouts, code with a language
  picker, dividers, tables, sub-page links, images and file attachments.
  - Type `/` for the block menu, or use Markdown shortcuts at the start of a
    line: `#`, `##`, `###`, `-`, `1.`, `[]`, `>` (toggle), `"` (quote),
    ` ``` `, `---`.
  - Ctrl/Cmd+B, I and U format text, Ctrl/Cmd+K adds a link and Ctrl/Cmd+E
    marks inline code.
  - Drag the ⋮⋮ handle to reorder blocks; click it to delete, duplicate,
    move or change a block's type.
  - Paste or drop files onto a page to upload them. Pasting several lines
    of Markdown turns each line into its own block.
- **Files**: one view lists every upload with its page, size and date, with
  download and delete buttons. You can also upload files there that don't
  belong to any page.
- **Search** (Ctrl/Cmd+P): finds text in page titles, block text, table
  cells and file names.
- **Export**: download any page as Markdown.
- **Autosave**: edits save about 0.7 s after you stop typing; the top bar
  shows Saving… / Saved.
- Dark mode follows your system setting.

## Run it

```bash
pip install -r notion_starrocks/requirements.txt
export NS_DB_HOST=<starrocks-fe-host>  NS_DB_PORT=9030  NS_DB_USER=root  NS_DB_PASSWORD=...
python -m notion_starrocks          # from the repository root → http://127.0.0.1:8000
```

The app creates the database (`NS_DB_NAME`, default `notion_workspace`) and its
tables the first time it starts.

To run StarRocks and the app together on your machine:

```bash
docker compose -f notion_starrocks/docker-compose.yml up --build
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `NS_DB_HOST` / `NS_DB_PORT` | `127.0.0.1` / `9030` | StarRocks FE, MySQL protocol |
| `NS_DB_USER` / `NS_DB_PASSWORD` | `root` / empty | |
| `NS_DB_NAME` | `notion_workspace` | database to create and use |
| `NS_REPLICATION_NUM` | `1` | table replicas; use `3` on a production cluster |
| `NS_MAX_UPLOAD_MB` | `100` | largest file accepted |
| `NS_CHUNK_KB` | `512` | file chunk size (stored base64, must stay under 1 MB) |
| `NS_CHUNKS_PER_INSERT` | `8` | chunks written per INSERT |
| `NS_WORKSPACE_NAME` | `My Workspace` | name shown in the sidebar |
| `NS_HOST` / `NS_PORT` | `127.0.0.1` / `8000` | where the web server listens |

The app has **no login**. Run it on your own machine or behind your own
authentication (a VPN, or a reverse proxy with SSO); don't expose it directly
to the internet.

## How it's stored

All four tables use the PRIMARY KEY model, so rows can be updated and deleted
in place (`schema.py`):

| Table | Key | Holds |
| --- | --- | --- |
| `ns_pages` | `id` | title, icon, cover, parent, sibling order, favorite and trash flags, timestamps |
| `ns_blocks` | `(page_id, id)` | block type, order, the block as JSON, and its plain text for search |
| `ns_files` | `id` | name, MIME type, size, SHA-256, owning page |
| `ns_file_chunks` | `(file_id, chunk_index)` | file bytes as base64, in 512 KB chunks |

Notes:

- Saving a page upserts all of its blocks in one INSERT, then deletes the
  blocks that were removed.
- File bytes are split into chunks because a StarRocks VARCHAR holds at most
  1 MB. Chunks are written several per INSERT to keep the number of tablet
  versions low. The `ns_files` row is written last, so a file only appears
  once its contents are fully stored. Downloads stream a few chunks at a
  time.
- SQL is sent with escaped literal values rather than server-side
  placeholders, the same approach `dag_pipeline/write_service_work.py` uses.
- Uploaded HTML and SVG files are served with `Content-Security-Policy:
  sandbox`, so they can't run scripts on the app's origin. Rich text is
  sanitised in the browser before it's displayed.

You can query the data directly, for example:

```sql
SELECT p.title, COUNT(*) AS blocks
FROM ns_pages p JOIN ns_blocks b ON b.page_id = p.id
WHERE NOT p.is_deleted GROUP BY p.title;
```

## API

| Method | Path | |
| --- | --- | --- |
| GET | `/api/pages[?trash=true]` | list pages (or the trash) |
| POST | `/api/pages` | create `{parent_id, title, icon, blocks}` |
| GET | `/api/pages/{id}` | page and its blocks |
| PATCH | `/api/pages/{id}` | `title`, `icon`, `cover`, `is_favorite`, `position`, `parent_id` |
| PUT | `/api/pages/{id}/blocks` | replace the page's blocks `{blocks: [...]}` |
| DELETE | `/api/pages/{id}[?forever=true]` | move to trash (with sub-pages), or delete permanently |
| POST | `/api/pages/{id}/restore` | restore from trash |
| DELETE | `/api/trash` | empty the trash |
| GET | `/api/pages/{id}/export.md` | Markdown export |
| GET | `/api/search?q=` | search titles, text and file names |
| GET / POST | `/api/files` | list files / upload (multipart: `file`, optional `page_id`) |
| GET / DELETE | `/api/files/{id}[?download=true]` | download / delete |

## Tests

```bash
pytest notion_starrocks/tests -q
```

The tests run against a real StarRocks at `NS_DB_HOST:NS_DB_PORT`, using
the database `notion_workspace_test`, which they drop and recreate. They are
skipped when StarRocks can't be reached.
