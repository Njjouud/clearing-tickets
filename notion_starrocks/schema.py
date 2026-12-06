"""StarRocks DDL for the workspace.

All tables use the PRIMARY KEY model so rows can be updated in place
(INSERT on an existing key is an upsert; UPDATE and DELETE work by key).
Bucket counts are left to StarRocks (automatic bucketing, 2.5.7+).
"""

# StarRocks' largest VARCHAR: 1 MB.
MAX_VARCHAR = 1048576


def statements(replication_num: int = 1) -> list[str]:
    props = f'PROPERTIES ("replication_num" = "{int(replication_num)}")'
    return [
        f"""
        CREATE TABLE IF NOT EXISTS ns_pages (
            id          VARCHAR(32)   NOT NULL COMMENT 'page id (uuid hex)',
            parent_id   VARCHAR(32)   NULL     COMMENT 'parent page; NULL = top level',
            title       VARCHAR(1024) NULL,
            icon        VARCHAR(64)   NULL     COMMENT 'emoji',
            cover       VARCHAR(1024) NULL     COMMENT 'CSS colour/gradient or file id',
            position    DOUBLE        NULL     COMMENT 'order among siblings',
            is_favorite BOOLEAN       NULL,
            is_deleted  BOOLEAN       NULL     COMMENT 'in trash',
            deleted_at  DATETIME      NULL,
            created_at  DATETIME      NULL,
            updated_at  DATETIME      NULL
        )
        PRIMARY KEY (id)
        COMMENT 'Notion-style pages'
        DISTRIBUTED BY HASH(id)
        {props}
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ns_blocks (
            page_id     VARCHAR(32)   NOT NULL,
            id          VARCHAR(32)   NOT NULL,
            position    INT           NULL     COMMENT 'order within the page',
            type        VARCHAR(32)   NULL     COMMENT 'paragraph, h1, todo, image, table, ...',
            content     VARCHAR({MAX_VARCHAR}) NULL COMMENT 'block JSON',
            plain_text  VARCHAR(65533) NULL    COMMENT 'text only, for search',
            created_at  DATETIME      NULL,
            updated_at  DATETIME      NULL
        )
        PRIMARY KEY (page_id, id)
        COMMENT 'content blocks of each page'
        DISTRIBUTED BY HASH(page_id)
        {props}
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ns_files (
            id          VARCHAR(32)   NOT NULL,
            page_id     VARCHAR(32)   NULL     COMMENT 'page it was uploaded to',
            name        VARCHAR(1024) NULL,
            mime        VARCHAR(255)  NULL,
            size        BIGINT        NULL     COMMENT 'bytes',
            chunk_count INT           NULL,
            sha256      VARCHAR(64)   NULL,
            is_deleted  BOOLEAN       NULL,
            created_at  DATETIME      NULL
        )
        PRIMARY KEY (id)
        COMMENT 'uploaded file metadata'
        DISTRIBUTED BY HASH(id)
        {props}
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ns_file_chunks (
            file_id     VARCHAR(32)   NOT NULL,
            chunk_index INT           NOT NULL,
            data        VARCHAR({MAX_VARCHAR}) NULL COMMENT 'base64 of the chunk bytes'
        )
        PRIMARY KEY (file_id, chunk_index)
        COMMENT 'uploaded file contents, base64 chunks'
        DISTRIBUTED BY HASH(file_id)
        {props}
        """,
    ]
