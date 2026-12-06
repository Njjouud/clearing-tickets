"""Settings for the Notion-style workspace, read from environment variables.

StarRocks speaks the MySQL protocol, so the connection settings are the
FE host and its query port (9030 by default).
"""
import os


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


DB_HOST = os.environ.get("NS_DB_HOST", "127.0.0.1")
DB_PORT = _int("NS_DB_PORT", 9030)
DB_USER = os.environ.get("NS_DB_USER", "root")
DB_PASSWORD = os.environ.get("NS_DB_PASSWORD", "")
DB_NAME = os.environ.get("NS_DB_NAME", "notion_workspace")

# 1 for a single-BE dev cluster; use 3 on a production cluster.
REPLICATION_NUM = _int("NS_REPLICATION_NUM", 1)

# Files are split into base64 chunks so each value stays under StarRocks'
# 1 MB VARCHAR limit (512 KB raw -> ~683 KB base64).
CHUNK_BYTES = _int("NS_CHUNK_KB", 512) * 1024
# Chunks written per INSERT. Fewer, larger loads keep tablet version counts low.
CHUNKS_PER_INSERT = _int("NS_CHUNKS_PER_INSERT", 8)
MAX_UPLOAD_BYTES = _int("NS_MAX_UPLOAD_MB", 100) * 1024 * 1024

WORKSPACE_NAME = os.environ.get("NS_WORKSPACE_NAME", "My Workspace")
