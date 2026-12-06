/* Notion-style workspace front end. Everything is stored through /api in StarRocks. */
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const h = (tag, attrs = {}, ...kids) => {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    else if (k === "html") el.innerHTML = v;
    else if (k === "style" && typeof v === "object") Object.assign(el.style, v);
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const kid of kids.flat()) if (kid != null && kid !== false) el.append(kid.nodeType ? kid : String(kid));
  return el;
};
const uid = () => crypto.randomUUID().replace(/-/g, "");
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmtSize = (n) => n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(1)} MB`;
const fmtDate = (s) => s ? new Date(s).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" }) : "";
const debounce = (fn, ms) => {
  let t = null;
  const d = (...a) => { clearTimeout(t); t = setTimeout(() => { t = null; fn(...a); }, ms); };
  d.flush = () => { if (t === null) return; clearTimeout(t); t = null; return fn(); };
  d.cancel = () => { clearTimeout(t); t = null; };
  return d;
};

async function api(path, opts = {}) {
  const init = { ...opts, headers: { ...(opts.headers || {}) } };
  if (opts.json !== undefined) { init.body = JSON.stringify(opts.json); init.headers["Content-Type"] = "application/json"; delete init.json; }
  const res = await fetch(path, init);
  if (!res.ok) {
    let msg = res.statusText;
    try { msg = (await res.json()).detail || msg; } catch {}
    throw new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
  }
  const type = res.headers.get("content-type") || "";
  return type.includes("json") ? res.json() : res.text();
}

function toast(msg, ms = 2600) {
  const t = $("#toast");
  t.textContent = msg; t.hidden = false;
  clearTimeout(toast.t); toast.t = setTimeout(() => (t.hidden = true), ms);
}

/* ── sanitising stored rich text ─────────────────────────────────────── */
const ALLOWED = new Set(["B", "STRONG", "I", "EM", "U", "S", "STRIKE", "CODE", "A", "BR"]);
function sanitize(html) {
  const tpl = document.createElement("template");
  tpl.innerHTML = html || "";
  const walk = (node) => {
    for (const child of [...node.childNodes]) {
      if (child.nodeType === 3) continue;
      if (child.nodeType !== 1 || !ALLOWED.has(child.tagName)) {
        if (child.nodeType === 1 && !["SCRIPT", "STYLE", "IFRAME", "OBJECT"].includes(child.tagName)) {
          walk(child);
          const isBlock = /^(DIV|P|LI|H\d)$/.test(child.tagName);
          if (isBlock && child.previousSibling) child.before(document.createElement("br"));
          child.replaceWith(...child.childNodes);
        } else child.remove();
        continue;
      }
      for (const attr of [...child.attributes]) {
        const keep = child.tagName === "A" && attr.name === "href" && /^(https?:|mailto:|#|\/)/i.test(attr.value.trim());
        if (!keep) child.removeAttribute(attr.name);
      }
      if (child.tagName === "A") { child.setAttribute("target", "_blank"); child.setAttribute("rel", "noopener noreferrer"); }
      walk(child);
    }
  };
  walk(tpl.content);
  return tpl.innerHTML;
}
const plain = (html) => { const d = document.createElement("div"); d.innerHTML = html || ""; return d.textContent; };

/* ── block catalogue ─────────────────────────────────────────────────── */
const TYPES = [
  { type: "paragraph", label: "Text", icon: "Aa", hint: "Plain text", keys: "text p" },
  { type: "h1", label: "Heading 1", icon: "H1", hint: "Big section heading", keys: "h1 heading title" },
  { type: "h2", label: "Heading 2", icon: "H2", hint: "Medium section heading", keys: "h2 heading" },
  { type: "h3", label: "Heading 3", icon: "H3", hint: "Small section heading", keys: "h3 heading" },
  { type: "bullet", label: "Bulleted list", icon: "•", hint: "Simple bulleted list", keys: "bullet ul list" },
  { type: "numbered", label: "Numbered list", icon: "1.", hint: "List with numbering", keys: "numbered ol list" },
  { type: "todo", label: "To-do list", icon: "☑", hint: "Track tasks with a checkbox", keys: "todo task check" },
  { type: "toggle", label: "Toggle", icon: "▸", hint: "Hide content inside", keys: "toggle collapse details" },
  { type: "quote", label: "Quote", icon: "❝", hint: "Capture a quote", keys: "quote blockquote" },
  { type: "callout", label: "Callout", icon: "💡", hint: "Make writing stand out", keys: "callout note info" },
  { type: "code", label: "Code", icon: "</>", hint: "Code snippet", keys: "code snippet" },
  { type: "divider", label: "Divider", icon: "—", hint: "Separate sections", keys: "divider hr line" },
  { type: "table", label: "Table", icon: "▦", hint: "Simple grid of cells", keys: "table grid" },
  { type: "page", label: "Page", icon: "📄", hint: "Embed a sub-page", keys: "page subpage" },
  { type: "image", label: "Image", icon: "🖼", hint: "Upload an image", keys: "image picture photo" },
  { type: "file", label: "File", icon: "📎", hint: "Upload any file", keys: "file upload attachment pdf" },
];
const TEXT_TYPES = new Set(["paragraph", "h1", "h2", "h3", "bullet", "numbered", "todo", "toggle", "quote", "callout"]);
const LIST_TYPES = new Set(["bullet", "numbered", "todo"]);
const LANGS = ["plain", "python", "sql", "javascript", "typescript", "json", "bash", "yaml", "html", "css", "java", "go", "rust"];
const EMOJIS = "📄📝📓📒📚📌📎🗂️📁📊📈🧾✅☑️⭐🔥💡🚀🎯🧠🛠️⚙️🔧🧪🐞💬📣🔔📅⏰🏠🏢🌍💼💰🧾🔒🔑🎨🎵📷🎬🍀🌱🌟🌈☕🍕🐱🐶🦊🐼🤖👋🙂😎🤔❤️".match(/\p{Extended_Pictographic}️?/gu);
const COVERS = {
  g1: "linear-gradient(135deg,#f6d365,#fda085)", g2: "linear-gradient(135deg,#a1c4fd,#c2e9fb)",
  g3: "linear-gradient(135deg,#84fab0,#8fd3f4)", g4: "linear-gradient(135deg,#fccb90,#d57eeb)",
  g5: "linear-gradient(135deg,#e0c3fc,#8ec5fc)", g6: "linear-gradient(135deg,#43e97b,#38f9d7)",
  g7: "linear-gradient(135deg,#30cfd0,#330867)", g8: "linear-gradient(135deg,#ff9a9e,#fecfef)",
  c1: "#e3e2e0", c2: "#fdecc8", c3: "#dbeddb", c4: "#d3e5ef",
};
const coverCss = (c) => !c ? "" : c.startsWith("file:") ? `url("/api/files/${c.slice(5).replace(/[^0-9a-f]/g, "")}") center/cover` : COVERS[c] || "";

/* ── state ───────────────────────────────────────────────────────────── */
const S = {
  pages: [],           // all live pages
  expanded: new Set(JSON.parse(localStorage.getItem("ns-expanded") || "[]")),
  page: null,          // current page (with .blocks)
  saving: false,
  dirty: false,
  route: "",
};
const byId = (id) => S.pages.find((p) => p.id === id);
const childrenOf = (id) => S.pages.filter((p) => (p.parent_id || null) === (id || null)).sort((a, b) => a.position - b.position);
const blockIndex = (id) => S.page.blocks.findIndex((b) => b.id === id);
const titleOf = (p) => (p && p.title) || "Untitled";
const iconOf = (p) => (p && p.icon) || "📄";

function setSaveState(text, err = false) {
  const el = $("#save-state");
  el.textContent = text; el.classList.toggle("err", err);
}

async function loadPages() {
  S.pages = await api("/api/pages");
  renderTree();
}

/* ── sidebar tree ────────────────────────────────────────────────────── */
function renderTree() {
  const tree = $("#page-tree");
  tree.replaceChildren(...childrenOf(null).map((p) => treeNode(p, 0)));
  if (!tree.children.length) tree.append(h("div", { class: "tree-empty" }, "No pages yet"));
  const favs = S.pages.filter((p) => p.is_favorite);
  $("#fav-section").hidden = !favs.length;
  $("#fav-tree").replaceChildren(...favs.map((p) => treeRow(p, 0, false)));
}

function treeRow(p, depth, withCaret = true) {
  const kids = childrenOf(p.id);
  const open = S.expanded.has(p.id);
  const row = h("div", {
    class: "tree-row" + (S.page && S.page.id === p.id ? " active" : ""),
    style: { paddingLeft: 4 + depth * 14 + "px" },
    draggable: "true",
    onclick: () => go(`#/page/${p.id}`),
    ondragstart: (e) => { e.dataTransfer.setData("text/x-page", p.id); e.dataTransfer.effectAllowed = "move"; },
    ondragover: (e) => { if (e.dataTransfer.types.includes("text/x-page")) { e.preventDefault(); e.stopPropagation(); row.classList.add("drop-into"); } },
    ondragleave: () => row.classList.remove("drop-into"),
    ondrop: (e) => { e.preventDefault(); e.stopPropagation(); row.classList.remove("drop-into"); movePage(e.dataTransfer.getData("text/x-page"), p.id); },
  },
    withCaret ? h("button", {
      class: "caret", title: open ? "Collapse" : "Expand",
      onclick: (e) => { e.stopPropagation(); toggleExpand(p.id); },
    }, kids.length ? (open ? "▼" : "▶") : "•") : null,
    h("span", { class: "ic" }, iconOf(p)),
    h("span", { class: "t" }, titleOf(p)),
    h("span", { class: "acts" },
      h("button", { class: "mini", title: "More", onclick: (e) => { e.stopPropagation(); pageMenu(p, e.currentTarget); } }, "⋯"),
      h("button", { class: "mini", title: "Add a page inside", onclick: (e) => { e.stopPropagation(); newPage(p.id); } }, "＋")),
  );
  return row;
}

function treeNode(p, depth) {
  const wrap = h("div", {}, treeRow(p, depth));
  if (S.expanded.has(p.id)) {
    const kids = childrenOf(p.id);
    if (kids.length) kids.forEach((k) => wrap.append(treeNode(k, depth + 1)));
    else wrap.append(h("div", { class: "tree-empty", style: { paddingLeft: 30 + depth * 14 + "px" } }, "No pages inside"));
  }
  return wrap;
}

function toggleExpand(id, force) {
  const on = force ?? !S.expanded.has(id);
  on ? S.expanded.add(id) : S.expanded.delete(id);
  localStorage.setItem("ns-expanded", JSON.stringify([...S.expanded]));
  renderTree();
}

async function movePage(id, parentId) {
  if (!id || id === parentId) return;
  try {
    await api(`/api/pages/${id}`, { method: "PATCH", json: { parent_id: parentId } });
    if (parentId) S.expanded.add(parentId);
    await loadPages();
    if (S.page) renderCrumbs();
  } catch (e) { toast(e.message); }
}

function pageMenu(p, anchor) {
  menu(anchor, [
    { label: p.is_favorite ? "Remove from favorites" : "Add to favorites", icon: "⭐", run: () => setPage(p.id, { is_favorite: !p.is_favorite }) },
    { label: "Add a page inside", icon: "＋", run: () => newPage(p.id) },
    { label: "Duplicate", icon: "⧉", run: () => duplicatePage(p.id) },
    p.parent_id && { label: "Move to top level", icon: "⇱", run: () => movePage(p.id, null) },
    { label: "Export as Markdown", icon: "⬇", run: () => (location.href = `/api/pages/${p.id}/export.md`) },
    { label: "Move to trash", icon: "🗑️", danger: true, run: () => trashPage(p.id) },
  ].filter(Boolean));
}

async function setPage(id, fields) {
  try {
    const updated = await api(`/api/pages/${id}`, { method: "PATCH", json: fields });
    const i = S.pages.findIndex((p) => p.id === id);
    if (i >= 0) S.pages[i] = updated;
    if (S.page && S.page.id === id) Object.assign(S.page, updated);
    renderTree();
    if (S.page && S.page.id === id) { renderCrumbs(); renderActions(); }
    return updated;
  } catch (e) { toast(e.message); }
}

async function newPage(parentId = null, title = "") {
  const p = await api("/api/pages", { method: "POST", json: { parent_id: parentId, title } });
  if (parentId) S.expanded.add(parentId);
  await loadPages();
  S.focusTitle = p.id;
  go(`#/page/${p.id}`);
  return p;
}

async function duplicatePage(id) {
  const src = await api(`/api/pages/${id}`);
  const blocks = src.blocks.map((b) => ({ ...b, id: uid() }));
  const p = await api("/api/pages", { method: "POST", json: { parent_id: src.parent_id, title: `${src.title || "Untitled"} (copy)`, icon: src.icon, blocks } });
  await loadPages();
  go(`#/page/${p.id}`);
}

async function trashPage(id) {
  await flushSave();
  await api(`/api/pages/${id}`, { method: "DELETE" });
  const wasOpen = S.page && (S.page.id === id || ancestors(S.page.id).some((a) => a.id === id));
  await loadPages();
  toast("Moved to trash");
  if (wasOpen) go("#/");
}

function ancestors(id) {
  const out = [];
  let p = byId(id);
  while (p && p.parent_id) { p = byId(p.parent_id); if (p) out.unshift(p); }
  return out;
}

/* ── popover menus ───────────────────────────────────────────────────── */
let popClose = null;
function openPopover(anchor, content, { onKey } = {}) {
  closePopover();
  const pop = $("#popover");
  pop.replaceChildren(content);
  pop.hidden = false;
  const r = anchor instanceof Element ? anchor.getBoundingClientRect() : anchor;
  const top = r.bottom + 4 + pop.offsetHeight > innerHeight ? Math.max(8, r.top - pop.offsetHeight - 4) : r.bottom + 4;
  pop.style.top = top + "px";
  pop.style.left = Math.min(r.left, innerWidth - pop.offsetWidth - 8) + "px";
  const outside = (e) => { if (!pop.contains(e.target) && e.target !== anchor) closePopover(); };
  const key = (e) => { if (e.key === "Escape") { e.preventDefault(); closePopover(); } else onKey?.(e); };
  setTimeout(() => document.addEventListener("mousedown", outside), 0);
  document.addEventListener("keydown", key, true);
  popClose = () => { document.removeEventListener("mousedown", outside); document.removeEventListener("keydown", key, true); };
}
function closePopover() {
  $("#popover").hidden = true;
  if (popClose) { const c = popClose; popClose = null; c(); }
}

function menu(anchor, items) {
  const list = h("div", {}, items.map((it) => it.section
    ? h("div", { class: "menu-label" }, it.section)
    : h("button", { class: "menu-item" + (it.danger ? " danger" : ""), onclick: () => { closePopover(); it.run(); } },
      h("span", { style: { width: "20px", textAlign: "center" } }, it.icon || ""), it.label)));
  openPopover(anchor, list);
}

function emojiPicker(anchor, onPick, allowRemove = true) {
  const grid = h("div", { class: "emoji-grid" }, EMOJIS.map((e) => h("button", { onclick: () => { closePopover(); onPick(e); } }, e)));
  openPopover(anchor, h("div", {},
    h("div", { class: "row", style: { justifyContent: "space-between", padding: "2px 4px 6px" } },
      h("span", { class: "menu-label", style: { padding: 0 } }, "Pick an icon"),
      allowRemove ? h("button", { class: "mini", onclick: () => { closePopover(); onPick(null); } }, "Remove") : null),
    grid));
}

/* ── routing ─────────────────────────────────────────────────────────── */
function go(hash) { if (location.hash === hash) route(); else location.hash = hash; }
window.addEventListener("hashchange", route);

async function route() {
  await flushSave();
  closePopover();
  document.body.classList.remove("side-open");
  const hash = location.hash || "#/";
  S.route = hash;
  const m = hash.match(/^#\/page\/([0-9a-f]{32})/);
  if (m) return openPage(m[1]);
  S.page = null;
  renderTree();
  $("#page-actions").replaceChildren();
  setSaveState("");
  if (hash.startsWith("#/files")) return renderFiles();
  if (hash.startsWith("#/trash")) return renderTrash();
  return renderHome();
}

function renderCrumbs() {
  const c = $("#crumbs");
  if (!S.page) return;
  const chain = [...ancestors(S.page.id), S.page];
  c.replaceChildren(...chain.flatMap((p, i) => [
    i ? h("span", { class: "sep" }, "/") : null,
    h("a", { href: `#/page/${p.id}` }, `${iconOf(p)} ${titleOf(p)}`),
  ]).filter(Boolean));
  document.title = titleOf(S.page);
}

function renderActions() {
  const p = S.page;
  $("#page-actions").replaceChildren(
    h("button", { title: "Favorite", onclick: () => setPage(p.id, { is_favorite: !p.is_favorite }) }, p.is_favorite ? "★" : "☆"),
    h("button", { title: "More", onclick: (e) => pageMenu(p, e.currentTarget) }, "⋯"),
  );
}

/* ── page view ───────────────────────────────────────────────────────── */
async function openPage(id) {
  let page;
  try { page = await api(`/api/pages/${id}`); } catch (e) {
    $("#view").replaceChildren(h("div", { class: "page" }, h("h1", { class: "view-title" }, "Page not found"), h("p", { class: "muted" }, e.message)));
    return;
  }
  if (page.is_deleted) {
    $("#view").replaceChildren(h("div", { class: "page" },
      h("h1", { class: "view-title" }, `${iconOf(page)} ${titleOf(page)}`),
      h("p", { class: "muted" }, "This page is in the trash."),
      h("div", { class: "row" },
        h("button", { class: "btn primary", onclick: async () => { await api(`/api/pages/${id}/restore`, { method: "POST" }); await loadPages(); route(); } }, "Restore page"),
        h("button", { class: "btn danger", onclick: () => deleteForever(id) }, "Delete forever"))));
    return;
  }
  if (!page.blocks.length) page.blocks = [{ id: uid(), type: "paragraph", text: "" }];
  S.page = page;
  ancestors(id).forEach((a) => S.expanded.add(a.id));
  renderTree(); renderCrumbs(); renderActions();
  setSaveState("");
  renderPage();
  // A page just created: put the caret in its title once it is on screen.
  if (S.focusTitle === id) { S.focusTitle = null; $(".page-title")?.focus(); }
}

function renderPage() {
  const p = S.page;
  const cover = coverCss(p.cover);
  const head = h("div", { class: "page-head" },
    p.icon ? h("div", { class: "page-icon", title: "Change icon", onclick: (e) => emojiPicker(e.currentTarget, (em) => setPage(p.id, { icon: em }).then(renderPage)) }, p.icon) : null,
    h("div", { class: "page-head-acts" },
      p.icon ? null : h("button", { onclick: (e) => emojiPicker(e.currentTarget, (em) => setPage(p.id, { icon: em }).then(renderPage), false) }, "☺ Add icon"),
      cover ? null : h("button", { onclick: (e) => coverPicker(e.currentTarget) }, "🖼 Add cover")),
  );
  const title = h("div", {
    class: "page-title", contenteditable: "plaintext-only", spellcheck: "true",
    oninput: () => { p.title = title.textContent; titleSave(); const s = byId(p.id); if (s) s.title = p.title; renderTree(); renderCrumbs(); },
    onkeydown: (e) => {
      if (e.key === "Enter" || (e.key === "ArrowDown")) { e.preventDefault(); focusBlock(S.page.blocks[0]?.id, 0); }
    },
  });
  title.textContent = p.title || "";
  const editor = h("div", { class: "editor", id: "editor" });
  const tail = h("div", { class: "add-block", onclick: () => {
    const last = p.blocks[p.blocks.length - 1];
    if (last && TEXT_TYPES.has(last.type) && !plain(last.text).trim()) return focusBlock(last.id, -1);
    insertBlock(p.blocks.length, { type: "paragraph", text: "" });
  } }, "Click to add a block, or type '/' for commands");
  const coverEl = cover ? h("div", { class: "cover", style: { background: cover } },
    h("div", { class: "cover-acts" },
      h("button", { onclick: (e) => coverPicker(e.currentTarget) }, "Change cover"),
      h("button", { onclick: () => setPage(p.id, { cover: null }).then(renderPage) }, "Remove"))) : null;
  $("#view").replaceChildren(
    ...(coverEl ? [coverEl] : []),
    h("div", { class: "page" + (cover ? " has-cover" : "") }, head, title, editor, tail),
  );
  renderBlocks();
}

function coverPicker(anchor) {
  const pick = (c) => { closePopover(); setPage(S.page.id, { cover: c }).then(renderPage); };
  openPopover(anchor, h("div", {},
    h("div", { class: "menu-label" }, "Gradients & colours"),
    h("div", { class: "cover-grid" }, Object.entries(COVERS).map(([k, v]) => h("button", { style: { background: v }, onclick: () => pick(k) }))),
    h("button", { class: "menu-item", onclick: () => { closePopover(); pickFiles(false, "image/*").then(async ([f]) => {
      if (!f) return; const up = await uploadFile(f, S.page.id); if (up) pick("file:" + up.id);
    }); } }, "⬆ Upload an image")));
}

const titleSave = debounce(() => S.page && api(`/api/pages/${S.page.id}`, { method: "PATCH", json: { title: S.page.title } })
  .then(() => setSaveState("Saved")).catch((e) => setSaveState("Not saved: " + e.message, true)), 500);

/* ── blocks: render ──────────────────────────────────────────────────── */
function renderBlocks() {
  const ed = $("#editor");
  if (!ed) return;
  let num = 0;
  ed.replaceChildren(...S.page.blocks.map((b) => {
    num = b.type === "numbered" ? num + 1 : 0;
    return blockEl(b, num);
  }));
}

function rerenderBlock(id) {
  const old = $(`.block[data-id="${id}"]`);
  const i = blockIndex(id);
  if (!old || i < 0) return renderBlocks();
  let num = 0;
  for (let j = 0; j <= i; j++) num = S.page.blocks[j].type === "numbered" ? num + 1 : 0;
  old.replaceWith(blockEl(S.page.blocks[i], num));
}

function editable(b, key, ph, extra = {}) {
  const el = h("div", {
    class: "txt", contenteditable: "true", "data-ph": ph, "data-key": key, spellcheck: "true",
    oninput: () => { b[key] = el.innerHTML === "<br>" ? "" : el.innerHTML; if (key === "text") shortcuts(b, el); markDirty(); },
    onkeydown: (e) => textKeys(e, b, el, key),
    onpaste: (e) => onPaste(e, b, el),
    ...extra,
  });
  el.innerHTML = sanitize(b[key] || "");
  return el;
}

function blockEl(b, num) {
  const wrap = h("div", { class: `block b-${b.type}` + (b.type === "todo" && b.checked ? " done" : "") + (b.type === "toggle" && b.open ? " open" : ""), "data-id": b.id });
  if (b.indent) wrap.style.marginLeft = b.indent * 24 + "px";
  const handle = h("div", { class: "handle" },
    h("button", { title: "Add below", onclick: () => insertBlock(blockIndex(b.id) + 1, { type: "paragraph", text: "" }) }, "＋"),
    h("button", { class: "drag", title: "Drag to move · click for menu", draggable: "true",
      onclick: (e) => blockMenu(b, e.currentTarget),
      ondragstart: (e) => { e.dataTransfer.setData("text/x-block", b.id); e.dataTransfer.effectAllowed = "move"; e.dataTransfer.setDragImage(wrap, 0, 0); },
    }, "⋮⋮"));
  wrap.append(handle);
  wrap.addEventListener("dragover", (e) => {
    if (!e.dataTransfer.types.includes("text/x-block")) return;
    e.preventDefault();
    const r = wrap.getBoundingClientRect();
    const above = e.clientY < r.top + r.height / 2;
    wrap.classList.toggle("drop-above", above); wrap.classList.toggle("drop-below", !above);
  });
  wrap.addEventListener("dragleave", () => wrap.classList.remove("drop-above", "drop-below"));
  wrap.addEventListener("drop", (e) => {
    const src = e.dataTransfer.getData("text/x-block");
    if (!src) return;
    e.preventDefault(); e.stopPropagation();
    const below = wrap.classList.contains("drop-below");
    wrap.classList.remove("drop-above", "drop-below");
    moveBlock(src, b.id, below);
  });

  const body = h("div", { class: "bbody" });
  const ph = { paragraph: "Type '/' for commands", h1: "Heading 1", h2: "Heading 2", h3: "Heading 3", bullet: "List", numbered: "List", todo: "To-do", toggle: "Toggle", quote: "Quote", callout: "Type something…" }[b.type] || "";
  switch (b.type) {
    case "bullet": wrap.insertBefore(h("div", { class: "marker" }, ["•", "◦", "▪"][(b.indent || 0) % 3]), null); break;
    case "numbered": wrap.append(h("div", { class: "marker" }, `${num}.`)); break;
    case "todo": wrap.append(h("input", { type: "checkbox", checked: !!b.checked, onchange: (e) => { b.checked = e.target.checked; wrap.classList.toggle("done", b.checked); markDirty(); } })); break;
    case "toggle": wrap.append(h("div", { class: "marker", onclick: () => { b.open = !b.open; rerenderBlock(b.id); markDirty(); } }, "▶")); break;
  }
  if (TEXT_TYPES.has(b.type)) {
    if (b.type === "callout") {
      body.append(h("span", { class: "cico", onclick: (e) => emojiPicker(e.currentTarget, (em) => { b.icon = em || "💡"; rerenderBlock(b.id); markDirty(); }, false) }, b.icon || "💡"));
    }
    body.append(editable(b, "text", ph));
    if (b.type === "toggle" && b.open) body.append(h("div", { class: "toggle-body" }, editable(b, "body", "Empty toggle. Type inside.")));
  } else if (b.type === "code") {
    const pre = h("pre", { contenteditable: "plaintext-only", spellcheck: "false",
      // innerText keeps line breaks however the browser inserted them (<br>, <div> or "\n").
      oninput: () => { b.text = pre.innerText.replace(/\n$/, ""); markDirty(); },
      onkeydown: (e) => {
        if (e.key === "Enter" && !e.metaKey && !e.ctrlKey) { e.preventDefault(); document.execCommand("insertText", false, "\n"); }
        else if (e.key === "Tab") { e.preventDefault(); document.execCommand("insertText", false, "  "); }
        else if (e.key === "Backspace" && !pre.textContent) { e.preventDefault(); removeBlock(b.id, true); }
        else if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) { e.preventDefault(); insertBlock(blockIndex(b.id) + 1, { type: "paragraph", text: "" }); }
      } });
    pre.textContent = b.text || "";
    body.append(
      h("select", { onchange: (e) => { b.language = e.target.value; markDirty(); } }, LANGS.map((l) => h("option", { value: l, selected: (b.language || "plain") === l }, l))),
      h("button", { class: "copy", onclick: () => navigator.clipboard.writeText(b.text || "").then(() => toast("Copied")) }, "Copy"),
      pre);
  } else if (b.type === "divider") {
    body.append(h("hr"));
    body.tabIndex = 0;
    body.addEventListener("keydown", (e) => { if (e.key === "Backspace" || e.key === "Delete") removeBlock(b.id, true); });
  } else if (b.type === "image") {
    if (b.file_id) {
      body.append(
        h("img", { src: `/api/files/${b.file_id}`, alt: b.caption || b.name || "", loading: "lazy", style: b.width ? { width: b.width } : {} }),
        editable(b, "caption", "Add a caption…", { class: "caption" }));
    } else body.append(uploadBox(b, "🖼 Click to upload an image", "image/*"));
  } else if (b.type === "file") {
    if (b.file_id) {
      body.append(h("a", { class: "file-card", href: `/api/files/${b.file_id}?download=true` },
        h("span", {}, "📎"), h("span", {}, b.name || "file"), h("span", { class: "sz" }, b.size != null ? fmtSize(b.size) : "")));
    } else body.append(uploadBox(b, "📎 Click to upload a file", ""));
  } else if (b.type === "page") {
    const child = byId(b.page_id);
    body.append(h("a", { class: "page-link", href: `#/page/${b.page_id}` },
      h("span", {}, iconOf(child)), h("span", { class: "t" }, child ? titleOf(child) : "Page in trash or deleted")));
  } else if (b.type === "table") {
    body.append(tableEl(b));
  }
  wrap.append(body);
  return wrap;
}

function uploadBox(b, label, accept) {
  return h("div", { class: "placeholder-box", onclick: async () => {
    const [f] = await pickFiles(false, accept);
    if (f) attachUpload(b, f);
  } }, label);
}

async function attachUpload(b, file) {
  setSaveState(`Uploading ${file.name}…`);
  const up = await uploadFile(file, S.page.id);
  if (!up) return;
  Object.assign(b, { file_id: up.id, name: up.name, size: up.size, mime: up.mime });
  rerenderBlock(b.id);
  markDirty();
}

function tableEl(b) {
  if (!Array.isArray(b.rows) || !b.rows.length) b.rows = [["", "", ""], ["", "", ""], ["", "", ""]];
  const table = h("table", {}, h("tbody", {}, b.rows.map((row, r) => h("tr", {}, row.map((cell, c) => {
    const td = h("div", { class: "cell", contenteditable: "true",
      oninput: () => { b.rows[r][c] = td.innerHTML === "<br>" ? "" : td.innerHTML; markDirty(); },
      onkeydown: (e) => {
        if (e.key === "Tab") {
          e.preventDefault();
          const cells = $$(".cell", table); const i = cells.indexOf(td) + (e.shiftKey ? -1 : 1);
          if (cells[i]) placeCaret(cells[i], -1);
          else if (!e.shiftKey) { b.rows.push(b.rows[0].map(() => "")); rerenderBlock(b.id); markDirty(); placeCaret($$(`.block[data-id="${b.id}"] .cell`).at(-b.rows[0].length), 0); }
        }
      } });
    td.innerHTML = sanitize(cell);
    return h("td", {}, td);
  })))));
  const edit = (fn) => () => { fn(); rerenderBlock(b.id); markDirty(); };
  return h("div", {}, table, h("div", { class: "table-acts" },
    h("button", { onclick: edit(() => b.rows.push(b.rows[0].map(() => ""))) }, "+ Row"),
    h("button", { onclick: edit(() => b.rows.forEach((r) => r.push(""))) }, "+ Column"),
    b.rows.length > 1 ? h("button", { onclick: edit(() => b.rows.pop()) }, "− Row") : null,
    b.rows[0].length > 1 ? h("button", { onclick: edit(() => b.rows.forEach((r) => r.pop())) }, "− Column") : null));
}

/* ── blocks: structure ───────────────────────────────────────────────── */
function newBlock(props) {
  const b = { id: uid(), type: "paragraph", text: "", ...props };
  if (b.type === "table" && !b.rows) b.rows = [["", "", ""], ["", "", ""], ["", "", ""]];
  return b;
}

function insertBlock(index, props, focus = true) {
  const b = newBlock(props);
  S.page.blocks.splice(index, 0, b);
  renderBlocks(); markDirty();
  if (focus) focusBlock(b.id, 0);
  return b;
}

function removeBlock(id, focusPrev = true) {
  const i = blockIndex(id);
  if (i < 0) return;
  S.page.blocks.splice(i, 1);
  if (!S.page.blocks.length) S.page.blocks.push(newBlock({}));
  renderBlocks(); markDirty();
  if (focusPrev) focusBlock(S.page.blocks[Math.max(0, i - 1)].id, -1);
}

function moveBlock(srcId, targetId, below) {
  if (srcId === targetId) return;
  const [b] = S.page.blocks.splice(blockIndex(srcId), 1);
  const t = blockIndex(targetId);
  S.page.blocks.splice(below ? t + 1 : t, 0, b);
  renderBlocks(); markDirty();
}

function changeType(b, type) {
  const old = b.type;
  b.type = type;
  if (type === "table" && !b.rows) b.rows = [[plain(b.text) || "", "", ""], ["", "", ""], ["", "", ""]];
  if (type === "code" && TEXT_TYPES.has(old)) b.text = plain(b.text);
  if (TEXT_TYPES.has(type) && old === "code") b.text = esc(b.text || "");
  if (!LIST_TYPES.has(type)) delete b.indent;
  rerenderBlock(b.id); markDirty();
  if (type === "image" || type === "file") $(`.block[data-id="${b.id}"] .placeholder-box`)?.click();
  else focusBlock(b.id, -1);
}

function blockMenu(b, anchor) {
  const i = blockIndex(b.id);
  menu(anchor, [
    { label: "Delete", icon: "🗑️", danger: true, run: () => removeBlock(b.id, false) },
    { label: "Duplicate", icon: "⧉", run: () => { const copy = JSON.parse(JSON.stringify(b)); copy.id = uid(); S.page.blocks.splice(i + 1, 0, copy); renderBlocks(); markDirty(); } },
    i > 0 && { label: "Move up", icon: "↑", run: () => moveBlock(b.id, S.page.blocks[i - 1].id, false) },
    i < S.page.blocks.length - 1 && { label: "Move down", icon: "↓", run: () => moveBlock(b.id, S.page.blocks[i + 1].id, true) },
    { section: "Turn into" },
    ...TYPES.filter((t) => t.type !== b.type && t.type !== "page" && (TEXT_TYPES.has(b.type) || b.type === "code" ? !["image", "file", "divider"].includes(t.type) : false))
      .map((t) => ({ label: t.label, icon: t.icon, run: () => changeType(b, t.type) })),
  ].filter(Boolean));
}

/* ── caret helpers ───────────────────────────────────────────────────── */
function caretOffset(el) {
  const sel = getSelection();
  if (!sel.rangeCount || !el.contains(sel.anchorNode)) return -1;
  const r = sel.getRangeAt(0).cloneRange();
  r.selectNodeContents(el); r.setEnd(sel.anchorNode, sel.anchorOffset);
  return r.toString().length;
}
function placeCaret(el, offset) {
  if (!el) return;
  el.focus();
  const sel = getSelection(); const r = document.createRange();
  if (offset < 0 || offset >= el.textContent.length) { r.selectNodeContents(el); r.collapse(false); }
  else {
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    let left = offset, node;
    while ((node = walker.nextNode())) {
      if (left <= node.length) { r.setStart(node, left); r.collapse(true); break; }
      left -= node.length;
    }
    if (!node) { r.selectNodeContents(el); r.collapse(false); }
  }
  sel.removeAllRanges(); sel.addRange(r);
}
function focusBlock(id, offset = 0) {
  const wrap = $(`.block[data-id="${id}"]`);
  if (!wrap) return;
  const el = wrap.querySelector(".txt, pre, .cell") || wrap.querySelector(".bbody");
  if (el.isContentEditable) placeCaret(el, offset); else el.focus?.();
  wrap.scrollIntoView({ block: "nearest" });
}
function atStart(el) { return caretOffset(el) === 0 && getSelection().isCollapsed; }
function atEnd(el) { return getSelection().isCollapsed && caretOffset(el) >= el.textContent.length; }

/* ── keyboard behaviour in text blocks ───────────────────────────────── */
function textKeys(e, b, el, key) {
  if (slash.open) return; // the slash menu handles keys while it is open
  const mod = e.metaKey || e.ctrlKey;
  if (key !== "text") {
    if (e.key === "Enter" && !e.shiftKey && key === "caption") { e.preventDefault(); insertBlock(blockIndex(b.id) + 1, { type: "paragraph" }); }
    return;
  }
  const i = blockIndex(b.id);
  if (mod && e.key.toLowerCase() === "k") {
    e.preventDefault();
    const url = prompt("Link URL");
    if (url && /^(https?:|mailto:|\/|#)/i.test(url.trim())) document.execCommand("createLink", false, url.trim());
    return;
  }
  if (mod && e.key.toLowerCase() === "e") { e.preventDefault(); wrapSelection("code"); return; }
  if (mod && e.shiftKey && e.key.toLowerCase() === "s") { e.preventDefault(); document.execCommand("strikeThrough"); return; }
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    const empty = !plain(b.text).trim();
    if (empty && (LIST_TYPES.has(b.type) || b.type === "quote" || b.type === "toggle")) {
      if (b.indent) { b.indent--; rerenderBlock(b.id); markDirty(); focusBlock(b.id); return; }
      return changeType(b, "paragraph");
    }
    // Split at the caret: what follows moves to a new block.
    const sel = getSelection();
    let rest = "";
    if (sel.rangeCount) {
      const r = sel.getRangeAt(0);
      r.deleteContents();
      const tail = document.createRange();
      tail.selectNodeContents(el); tail.setStart(r.endContainer, r.endOffset);
      const frag = tail.extractContents();
      const tmp = h("div"); tmp.append(frag); rest = tmp.innerHTML;
      b.text = el.innerHTML === "<br>" ? "" : el.innerHTML;
    }
    const nextType = LIST_TYPES.has(b.type) ? b.type : "paragraph";
    const atHeadStart = !plain(b.text) && plain(rest);
    if (atHeadStart && i >= 0) {
      // Enter at the very start: push an empty block above, like Notion.
      b.text = rest;
      insertBlock(i, { type: "paragraph" }, false);
      focusBlock(b.id, 0);
      return;
    }
    insertBlock(i + 1, { type: nextType, text: plain(rest) ? rest : "", indent: LIST_TYPES.has(b.type) ? b.indent : undefined });
    return;
  }
  if (e.key === "Backspace" && atStart(el)) {
    if (b.type !== "paragraph") { e.preventDefault(); if (b.indent) { b.indent--; rerenderBlock(b.id); markDirty(); focusBlock(b.id, 0); } else changeType(b, "paragraph"); focusBlock(b.id, 0); return; }
    const prev = S.page.blocks[i - 1];
    if (!prev) return;
    e.preventDefault();
    if (TEXT_TYPES.has(prev.type)) {
      const joinAt = plain(prev.text).length;
      prev.text = (prev.text || "") + (b.text || "");
      S.page.blocks.splice(i, 1);
      renderBlocks(); markDirty();
      focusBlock(prev.id, joinAt);
    } else if (!plain(b.text).trim()) {
      removeBlock(b.id);
    } else focusBlock(prev.id, -1);
    return;
  }
  if (e.key === "Delete" && atEnd(el)) {
    const next = S.page.blocks[i + 1];
    if (next && TEXT_TYPES.has(next.type)) {
      e.preventDefault();
      const joinAt = plain(b.text).length;
      b.text = (b.text || "") + (next.text || "");
      S.page.blocks.splice(i + 1, 1);
      renderBlocks(); markDirty(); focusBlock(b.id, joinAt);
    }
    return;
  }
  if (e.key === "Tab") {
    e.preventDefault();
    if (LIST_TYPES.has(b.type) || b.type === "paragraph") {
      const off = caretOffset(el);
      b.indent = Math.max(0, Math.min(4, (b.indent || 0) + (e.shiftKey ? -1 : 1))) || undefined;
      rerenderBlock(b.id); markDirty(); focusBlock(b.id, off);
    }
    return;
  }
  if (e.key === "ArrowUp" && atStart(el) && i > 0) { e.preventDefault(); focusBlock(S.page.blocks[i - 1].id, -1); return; }
  if (e.key === "ArrowUp" && atStart(el) && i === 0) { e.preventDefault(); placeCaret($(".page-title"), -1); return; }
  if (e.key === "ArrowDown" && atEnd(el) && i < S.page.blocks.length - 1) { e.preventDefault(); focusBlock(S.page.blocks[i + 1].id, 0); return; }
  if (e.key === "/" && !mod) {
    // Note where the '/' goes now: with fast typing more text may arrive before the menu opens.
    const at = getSelection().isCollapsed ? caretOffset(el) : -1;
    if (at >= 0) setTimeout(() => openSlash(b, el, at + 1), 0);
  }
}

function wrapSelection(tag) {
  const sel = getSelection();
  if (!sel.rangeCount || sel.isCollapsed) return;
  const r = sel.getRangeAt(0);
  const node = document.createElement(tag);
  node.append(r.extractContents());
  r.insertNode(node);
  node.closest("[contenteditable]")?.dispatchEvent(new Event("input"));
}

/* markdown-style shortcuts typed at the start of a block */
const SHORTCUTS = [
  [/^#\s/, "h1"], [/^##\s/, "h2"], [/^###\s/, "h3"], [/^[-*+]\s/, "bullet"], [/^1[.)]\s/, "numbered"],
  [/^\[ ?\]\s/, "todo"], [/^\[x\]\s/i, "todo", { checked: true }], [/^>\s/, "toggle"], [/^"\s/, "quote"], [/^```/, "code"], [/^---$/, "divider"],
];
function shortcuts(b, el) {
  if (b.type !== "paragraph") return;
  const txt = el.textContent.replace(/ /g, " ");
  for (const [re, type, extra] of SHORTCUTS) {
    const m = txt.match(re);
    if (!m) continue;
    if (type === "divider") {
      b.type = "divider"; b.text = "";
      const i = blockIndex(b.id);
      S.page.blocks.splice(i + 1, 0, newBlock({}));
      renderBlocks(); markDirty(); focusBlock(S.page.blocks[i + 1].id);
      return;
    }
    b.text = esc(txt.slice(m[0].length));
    Object.assign(b, extra || {});
    changeType(b, type);
    focusBlock(b.id, 0);
    return;
  }
}

async function onPaste(e, b, el) {
  const files = [...(e.clipboardData?.files || [])];
  if (files.length) {
    e.preventDefault();
    return uploadAsBlocks(files, blockIndex(b.id) + 1);
  }
  const html = e.clipboardData.getData("text/html");
  const text = e.clipboardData.getData("text/plain");
  e.preventDefault();
  // Multi-line plain text becomes one block per line.
  const lines = text.split(/\r?\n/);
  if (lines.length > 1 && b.type !== "code") {
    document.execCommand("insertText", false, lines[0]);
    let at = blockIndex(b.id) + 1;
    const created = lines.slice(1).map((ln) => {
      let type = "paragraph", t = ln;
      const m = ln.match(/^(#{1,3})\s+(.*)$/) || null;
      if (m) { type = "h" + m[1].length; t = m[2]; }
      else if (/^\s*[-*+]\s+/.test(ln)) { type = "bullet"; t = ln.replace(/^\s*[-*+]\s+/, ""); }
      else if (/^\s*\d+[.)]\s+/.test(ln)) { type = "numbered"; t = ln.replace(/^\s*\d+[.)]\s+/, ""); }
      else if (/^\s*- \[[ x]\]\s+/i.test(ln)) { type = "todo"; t = ln.replace(/^\s*- \[[ x]\]\s+/i, ""); }
      return newBlock({ type, text: esc(t) });
    });
    S.page.blocks.splice(at, 0, ...created);
    renderBlocks(); markDirty();
    focusBlock(created.at(-1).id, -1);
    return;
  }
  if (html) document.execCommand("insertHTML", false, sanitize(html));
  else document.execCommand("insertText", false, text);
}

/* ── slash command menu ──────────────────────────────────────────────── */
const slash = { open: false };
function openSlash(b, el, startOffset) {
  // startOffset: text offset just after the '/'
  if (startOffset < 1 || el.textContent[startOffset - 1] !== "/" || !document.contains(el)) return;
  const before = el.textContent.slice(0, startOffset - 1);
  if (before && !/\s$/.test(before)) return; // a '/' inside a word, e.g. a URL
  const sel = getSelection();
  const rect = sel.rangeCount ? sel.getRangeAt(0).getBoundingClientRect() : el.getBoundingClientRect();
  const anchor = rect.width || rect.height ? rect : el.getBoundingClientRect();
  let active = 0, items = TYPES;
  const list = h("div");
  const query = () => el.textContent.slice(startOffset, Math.max(startOffset, caretOffset(el)));
  const draw = () => {
    const q = query().toLowerCase();
    items = TYPES.filter((t) => !q || t.label.toLowerCase().includes(q) || t.keys.includes(q));
    active = Math.min(active, Math.max(0, items.length - 1));
    list.replaceChildren(h("div", { class: "menu-label" }, "Basic blocks"),
      ...(items.length ? items.map((t, i) => h("button", { class: "menu-item" + (i === active ? " on" : ""), onmousedown: (e) => { e.preventDefault(); choose(t); } },
        h("span", { class: "mi" }, t.icon), h("span", {}, t.label, h("small", {}, t.hint)))) : [h("div", { class: "menu-empty" }, "No results")]));
    list.querySelector(".on")?.scrollIntoView({ block: "nearest" });
  };
  const choose = async (t) => {
    close();
    // remove "/query" from the text
    const full = el.textContent;
    const end = Math.max(startOffset, caretOffset(el));
    const r = document.createRange();
    const pos = (off) => { const w = document.createTreeWalker(el, NodeFilter.SHOW_TEXT); let n, left = off; while ((n = w.nextNode())) { if (left <= n.length) return [n, left]; left -= n.length; } return [el, el.childNodes.length]; };
    const [sn, so] = pos(startOffset - 1), [en, eo] = pos(end);
    r.setStart(sn, so); r.setEnd(en, eo); r.deleteContents();
    b.text = el.innerHTML === "<br>" ? "" : el.innerHTML;
    const empty = !full.slice(0, startOffset - 1).trim() && !full.slice(end).trim();
    if (t.type === "page") {
      const child = await api("/api/pages", { method: "POST", json: { parent_id: S.page.id, title: "" } });
      await loadPages();
      if (empty) { b.type = "page"; b.page_id = child.id; b.text = ""; rerenderBlock(b.id); markDirty(); }
      else insertBlock(blockIndex(b.id) + 1, { type: "page", page_id: child.id }, false);
      await flushSave();
      S.focusTitle = child.id;
      go(`#/page/${child.id}`);
      return;
    }
    if (empty) changeType(b, t.type);
    else {
      const nb = insertBlock(blockIndex(b.id) + 1, { type: t.type });
      if (t.type === "image" || t.type === "file") $(`.block[data-id="${nb.id}"] .placeholder-box`)?.click();
    }
    if (t.type === "divider") {
      const i = blockIndex(b.id);
      if (!S.page.blocks[i + 1]) insertBlock(i + 1, { type: "paragraph" });
      else focusBlock(S.page.blocks[i + 1].id);
    }
  };
  const onInput = () => {
    const off = caretOffset(el);
    if (off < startOffset || el.textContent[startOffset - 1] !== "/" || /\s{2}$/.test(query())) return close();
    draw();
  };
  const close = () => { slash.open = false; el.removeEventListener("input", onInput); el.removeEventListener("blur", onBlur); closePopover(); };
  const onBlur = () => setTimeout(() => slash.open && close(), 150);
  slash.open = true;
  el.addEventListener("input", onInput);
  el.addEventListener("blur", onBlur);
  draw();
  openPopover(anchor, list, {
    onKey: (e) => {
      if (e.key === "ArrowDown") { e.preventDefault(); active = (active + 1) % Math.max(1, items.length); draw(); }
      else if (e.key === "ArrowUp") { e.preventDefault(); active = (active - 1 + items.length) % Math.max(1, items.length); draw(); }
      else if (e.key === "Enter" || e.key === "Tab") { e.preventDefault(); e.stopPropagation(); if (items[active]) choose(items[active]); else close(); }
    },
  });
  const prevClose = popClose;
  popClose = () => { slash.open = false; prevClose?.(); };
}

/* ── saving ──────────────────────────────────────────────────────────── */
function markDirty() {
  S.dirty = true;
  setSaveState("Editing…");
  saveSoon();
}
const saveSoon = debounce(() => saveBlocks(), 700);

async function saveBlocks() {
  if (!S.page || !S.dirty) return;
  if (S.saving) { saveSoon(); return; }
  S.saving = true; S.dirty = false;
  const page = S.page;
  setSaveState("Saving…");
  try {
    await api(`/api/pages/${page.id}/blocks`, { method: "PUT", json: { blocks: page.blocks } });
    if (!S.dirty) setSaveState("Saved");
  } catch (e) {
    S.dirty = true;
    setSaveState("Not saved: " + e.message, true);
  } finally { S.saving = false; }
}
async function flushSave() {
  await titleSave.flush();
  saveSoon.cancel();
  while (S.saving) await new Promise((r) => setTimeout(r, 50));
  if (S.dirty) await saveBlocks();
}
window.addEventListener("beforeunload", (e) => { if (S.dirty || S.saving) { saveBlocks(); e.preventDefault(); e.returnValue = ""; } });

/* ── files ───────────────────────────────────────────────────────────── */
function pickFiles(multiple = true, accept = "") {
  // A fresh input each time: browsers can ignore a second click on a reused one.
  return new Promise((resolve) => {
    const input = h("input", { type: "file", multiple, accept: accept || null, hidden: true });
    input.addEventListener("change", () => { resolve([...input.files]); input.remove(); });
    input.addEventListener("cancel", () => { resolve([]); input.remove(); });
    document.body.append(input);
    input.click();
  });
}

async function uploadFile(file, pageId) {
  const fd = new FormData();
  fd.append("file", file);
  if (pageId) fd.append("page_id", pageId);
  try {
    const up = await api("/api/files", { method: "POST", body: fd });
    setSaveState("Uploaded " + file.name);
    return up;
  } catch (e) { setSaveState("Upload failed", true); toast(`${file.name}: ${e.message}`, 5000); return null; }
}

async function uploadAsBlocks(files, index) {
  for (const f of files) {
    const isImg = f.type.startsWith("image/");
    const b = insertBlock(index++, { type: isImg ? "image" : "file" }, false);
    await attachUpload(b, f);
  }
}

// Dropping files anywhere on an open page uploads them into it.
document.addEventListener("dragover", (e) => { if (S.page && e.dataTransfer.types.includes("Files")) { e.preventDefault(); document.body.classList.add("dragging-files"); } });
document.addEventListener("dragleave", (e) => { if (!e.relatedTarget) document.body.classList.remove("dragging-files"); });
document.addEventListener("drop", (e) => {
  document.body.classList.remove("dragging-files");
  if (!S.page || !e.dataTransfer.files.length) return;
  e.preventDefault();
  const target = e.target.closest?.(".block");
  const index = target ? blockIndex(target.dataset.id) + 1 : S.page.blocks.length;
  uploadAsBlocks([...e.dataTransfer.files], index);
});

async function renderFiles() {
  $("#crumbs").replaceChildren(h("span", {}, "📎 Files"));
  document.title = "Files";
  const files = await api("/api/files");
  const total = files.reduce((n, f) => n + (f.size || 0), 0);
  const zone = h("div", { class: "dropzone",
    onclick: async () => { const fs = await pickFiles(true); for (const f of fs) await uploadFile(f, null); renderFiles(); },
    ondragover: (e) => { e.preventDefault(); e.stopPropagation(); zone.classList.add("over"); },
    ondragleave: () => zone.classList.remove("over"),
    ondrop: async (e) => { e.preventDefault(); e.stopPropagation(); zone.classList.remove("over"); for (const f of e.dataTransfer.files) await uploadFile(f, null); renderFiles(); },
  }, "Drop files here or click to upload — they are stored in StarRocks");
  $("#view").replaceChildren(h("div", { class: "page wide" },
    h("h1", { class: "view-title" }, "📎 Files"),
    h("p", { class: "muted" }, `${files.length} file${files.length === 1 ? "" : "s"} · ${fmtSize(total)}`),
    zone,
    files.length ? h("table", { class: "list" },
      h("thead", {}, h("tr", {}, ["", "Name", "Page", "Size", "Uploaded", ""].map((t) => h("th", {}, t)))),
      h("tbody", {}, files.map((f) => h("tr", {},
        h("td", {}, f.mime?.startsWith("image/") ? h("img", { class: "thumb", src: f.url, loading: "lazy" }) : "📄"),
        h("td", {}, h("a", { href: f.url, target: "_blank", rel: "noopener" }, f.name)),
        h("td", {}, f.page_id ? h("a", { href: `#/page/${f.page_id}` }, `${f.page_icon || "📄"} ${f.page_title || "Untitled"}`) : h("span", { class: "muted" }, "—")),
        h("td", {}, fmtSize(f.size || 0)),
        h("td", { class: "muted" }, fmtDate(f.created_at)),
        h("td", {}, h("div", { class: "row" },
          h("a", { class: "btn", href: f.url + "?download=true" }, "Download"),
          h("button", { class: "btn danger", onclick: async () => {
            if (!confirm(`Delete "${f.name}" permanently?`)) return;
            await api(`/api/files/${f.id}`, { method: "DELETE" }); renderFiles();
          } }, "Delete"))))))) : null));
}

/* ── home & trash ────────────────────────────────────────────────────── */
function renderHome() {
  $("#crumbs").replaceChildren(h("span", {}, "🏠 Home"));
  document.title = "Home";
  const recent = [...S.pages].sort((a, b) => (b.updated_at || "").localeCompare(a.updated_at || "")).slice(0, 12);
  $("#view").replaceChildren(h("div", { class: "page wide" },
    h("h1", { class: "view-title" }, greeting()),
    h("div", { class: "row", style: { marginBottom: "24px" } },
      h("button", { class: "btn primary", onclick: () => newPage() }, "＋ New page"),
      h("button", { class: "btn", onclick: () => go("#/files") }, "📎 Upload files"),
      h("button", { class: "btn", onclick: openSearch }, "🔍 Search")),
    h("div", { class: "menu-label", style: { padding: "0 0 8px" } }, "Recently edited"),
    recent.length ? h("div", { class: "cards" }, recent.map((p) => h("a", { class: "card", href: `#/page/${p.id}` },
      h("div", { class: "cv", style: { background: coverCss(p.cover) || "" } }),
      h("div", { class: "ci" }, iconOf(p)),
      h("div", { class: "ct" }, titleOf(p)),
      h("div", { class: "cd" }, fmtDate(p.updated_at))))) : h("p", { class: "muted" }, "Nothing here yet. Create your first page.")));
}
function greeting() {
  const hr = new Date().getHours();
  return hr < 12 ? "Good morning" : hr < 18 ? "Good afternoon" : "Good evening";
}

async function renderTrash() {
  $("#crumbs").replaceChildren(h("span", {}, "🗑️ Trash"));
  document.title = "Trash";
  const all = await api("/api/pages?trash=true");
  const ids = new Set(all.map((p) => p.id));
  const roots = all.filter((p) => !ids.has(p.parent_id));
  $("#view").replaceChildren(h("div", { class: "page wide" },
    h("h1", { class: "view-title" }, "🗑️ Trash"),
    roots.length ? h("div", { class: "row", style: { marginBottom: "12px" } },
      h("button", { class: "btn danger", onclick: async () => {
        if (!confirm("Permanently delete everything in the trash, including files on those pages?")) return;
        await api("/api/trash", { method: "DELETE" }); renderTrash();
      } }, "Empty trash")) : null,
    roots.length ? h("table", { class: "list" },
      h("thead", {}, h("tr", {}, ["Page", "Deleted", ""].map((t) => h("th", {}, t)))),
      h("tbody", {}, roots.map((p) => h("tr", {},
        h("td", {}, `${iconOf(p)} ${titleOf(p)}`, all.some((c) => c.parent_id === p.id) ? h("span", { class: "muted" }, "  (with sub-pages)") : null),
        h("td", { class: "muted" }, fmtDate(p.deleted_at)),
        h("td", {}, h("div", { class: "row" },
          h("button", { class: "btn", onclick: async () => { await api(`/api/pages/${p.id}/restore`, { method: "POST" }); await loadPages(); renderTrash(); toast("Restored"); } }, "Restore"),
          h("button", { class: "btn danger", onclick: () => deleteForever(p.id) }, "Delete forever"))))))) : h("p", { class: "muted" }, "Trash is empty.")));
}

async function deleteForever(id) {
  if (!confirm("Delete this page, its sub-pages and their files permanently?")) return;
  await api(`/api/pages/${id}?forever=true`, { method: "DELETE" });
  await loadPages();
  go("#/trash");
}

/* ── search ──────────────────────────────────────────────────────────── */
function openSearch() {
  const input = h("input", { class: "search-input", placeholder: "Search pages, text and file names…", autocomplete: "off" });
  const results = h("div", { class: "search-results" });
  let active = 0, found = [];
  const draw = () => results.replaceChildren(...(found.length ? found.map((r, i) => {
    const q = input.value.trim();
    const mark = (s) => q ? esc(s).replace(new RegExp(q.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "gi"), (m) => `<mark>${m}</mark>`) : esc(s);
    return h("a", { class: "result" + (i === active ? " on" : ""), href: `#/page/${r.page.id}`, onclick: closeModal },
      h("div", { html: `${esc(iconOf(r.page))} ${mark(titleOf(r.page))}` }),
      r.snippet ? h("div", { class: "snip", html: mark(r.snippet) }) : null);
  }) : [h("div", { class: "menu-empty" }, input.value.trim() ? "No results" : "Type to search")]));
  const run = debounce(async () => {
    const q = input.value.trim();
    found = q ? await api(`/api/search?q=${encodeURIComponent(q)}`) : [...S.pages].sort((a, b) => (b.updated_at || "").localeCompare(a.updated_at || "")).slice(0, 8).map((p) => ({ page: p, snippet: "" }));
    active = 0; draw();
  }, 180);
  input.addEventListener("input", run);
  input.addEventListener("keydown", (e) => {
    if (e.key === "ArrowDown") { e.preventDefault(); active = Math.min(found.length - 1, active + 1); draw(); }
    else if (e.key === "ArrowUp") { e.preventDefault(); active = Math.max(0, active - 1); draw(); }
    else if (e.key === "Enter" && found[active]) { closeModal(); go(`#/page/${found[active].page.id}`); }
  });
  $("#modal").replaceChildren(input, results);
  $("#modal-bg").hidden = false;
  input.focus(); run();
}
function closeModal() { $("#modal-bg").hidden = true; }
$("#modal-bg").addEventListener("mousedown", (e) => { if (e.target.id === "modal-bg") closeModal(); });

/* ── global keys & boot ──────────────────────────────────────────────── */
document.addEventListener("keydown", (e) => {
  const mod = e.metaKey || e.ctrlKey;
  if (mod && (e.key.toLowerCase() === "p" || (e.key.toLowerCase() === "k" && !document.activeElement?.isContentEditable))) { e.preventDefault(); openSearch(); }
  else if (e.key === "Escape" && !$("#modal-bg").hidden) closeModal();
  else if (mod && e.key.toLowerCase() === "s") { e.preventDefault(); flushSave(); }
  else if (mod && e.key === "\\") { e.preventDefault(); toggleSidebar(); }
});
function toggleSidebar() {
  if (innerWidth <= 760) document.body.classList.toggle("side-open");
  else document.body.classList.toggle("side-hidden");
}
$("#btn-menu").onclick = toggleSidebar;
$("#btn-search").onclick = openSearch;
$("#btn-new-page").onclick = () => newPage();
$("#btn-new-root").onclick = () => newPage();
// Drop a page on the "Pages" area (not on a row) to move it to the top level.
$("#page-tree").addEventListener("dragover", (e) => { if (e.dataTransfer.types.includes("text/x-page")) { e.preventDefault(); $("#page-tree").classList.add("drop-into"); } });
$("#page-tree").addEventListener("dragleave", () => $("#page-tree").classList.remove("drop-into"));
$("#page-tree").addEventListener("drop", (e) => { $("#page-tree").classList.remove("drop-into"); const id = e.dataTransfer.getData("text/x-page"); if (id) { e.preventDefault(); movePage(id, null); } });

(async function boot() {
  try {
    const hl = await api("/api/health");
    $("#ws-name").textContent = "📓 " + hl.workspace;
    $("#db-status").textContent = "● Connected to StarRocks";
  } catch (e) {
    $("#db-status").textContent = "● StarRocks unreachable: " + e.message;
    $("#db-status").classList.add("err");
  }
  try { await loadPages(); } catch (e) { toast(e.message, 6000); }
  route();
})();
