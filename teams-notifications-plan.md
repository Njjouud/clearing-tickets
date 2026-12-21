# Teams notifications: plan

Status: **proposal, not built**. The preview video (`teams-notifications-preview.mp4`) is a mock-up: the
settings section and the Teams chat panel are drawn on top of the real app.

## What it does

Each teamspace can post its changes to **one Microsoft Teams chat**. A teamspace owner (or an admin)
sets it up inside the workspace and chooses what gets sent.

## Teams side (done once per chat, in Teams)

1. Open the group chat → **⋯** → **Workflows**.
2. Choose **"Send webhook alerts to a chat"** (or "…to a channel" for a channel), name it, finish.
3. Copy the link Teams shows. Anyone with it can post into that chat, so treat it like a password.

## App side

### Where
**Settings → Teamspaces → [team] → 🔔 Teams notifications**, below the member list.
Only the teamspace's owners and workspace admins see and change it.

### Settings (one set per teamspace)

| Setting | Choices | Default |
|---|---|---|
| Teams chat link | the workflow link; hidden after saving, never sent back to the browser | — |
| Send test | posts "✅ Test from <workspace>" and shows success or the error | — |
| Pages | Created · Edited · Deleted | off |
| Database entries | Added · Edited · Deleted | Added, Edited |
| Comments | New comments | off |
| Only these databases | pick databases in the teamspace; none = all | none |
| Edits that count | per chosen database, pick columns; none = any column | none |
| On / Off | switch | off until saved |

### The message
An Adaptive Card in the chat:

- **Title:** who did what: *"✏️ Sara Ali changed “Annual leave – Ahmed”"*, *"🆕 … added …"*, *"🗑️ … deleted …"*, *"💬 … commented on …"*
- **Where:** the database or parent page
- **What changed:** for edits, *Column: old → new* (up to 5 lines). For a new entry, its main columns.
- **Button:** **Open in app**, linking to the page or entry (needs the app's public address, `NS_PUBLIC_URL`)

### Rules
- **Teamspaces only.** Private pages, and pages only shared with guests, never post.
- **Combining:** changes to the same page or entry by the same person within **60 seconds** are
  combined into one card with the final values, so typing a title doesn't post on every keystroke.
- **Deletes and restores** post once. Moving a page into another teamspace counts as a delete in the old
  teamspace and a create in the new one.
- **Failures never block the app.** Sending happens in the background. If Teams rejects or can't be
  reached, the app retries twice and then shows the error and its time under the settings. After 20
  failures in a row it turns itself off and says so.
- **Rate limit:** at most 1 message per second per chat, to stay under Teams' limits. Anything above
  that is queued.

## How it will be built

| Part | Change |
|---|---|
| `schema.py` | new table `notion__space_notify` (space_id, url, events, databases, columns, enabled, last_error, updated_at) |
| `notify_teams.py` (new) | settings read/save; event filter; 60-second combine queue; background sender with retries; Adaptive Card builder |
| `app.py` | GET/PUT `/api/spaces/{id}/teams` and POST `/api/spaces/{id}/teams/test` (owners/admins only); one call to record the event in the endpoints that create, edit, delete or restore pages and entries, and add comments |
| `static/app.js` | the settings section in teamspace settings |
| `config.py` | `NS_PUBLIC_URL` (for "Open in app"), `NS_TEAMS_CA_FILE` (optional, for a company proxy certificate) |
| tests | a fake Teams endpoint: filters, combining, retries, private pages never sent, only owners can change it |
| README | setup steps and settings table |

**Security:** the link is stored on the server like the Jira token and never returned to the browser.
Only `https://` links are accepted. Certificates are always checked (a company certificate can be added
with `NS_TEAMS_CA_FILE`; checking is never turned off). Messages contain titles and changed values, so
pick columns carefully if the chat has people outside the teamspace.

**Network:** the server running the app must be able to reach Microsoft's workflow address (a
`*.logic.azure.com` or `*.powerplatform.com` host). On a company network this may need IT to allow it.

## Files to copy to GitLab after it's built
`notion_starrocks/notify_teams.py` (new), `app.py`, `schema.py`, `config.py`, `static/app.js`, `README.md`.
