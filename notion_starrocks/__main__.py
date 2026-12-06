"""python -m notion_starrocks  →  serve on http://127.0.0.1:8000"""
import os

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "notion_starrocks.app:app",
        host=os.environ.get("NS_HOST", "127.0.0.1"),
        port=int(os.environ.get("NS_PORT", "8000")),
    )
