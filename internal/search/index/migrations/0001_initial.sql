-- Immutable search shards stored in object storage at
-- repos/<repository_id>/search/shards/<shard_id hex>.
CREATE TABLE search_shard (
    repository_id bigint      NOT NULL,
    shard_id      bytea       NOT NULL,
    level         smallint    NOT NULL,
    doc_count     bigint      NOT NULL,
    byte_size     bigint      NOT NULL,
    raw_bytes     bigint      NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    retired_at    timestamptz,
    PRIMARY KEY (repository_id, shard_id)
);
CREATE INDEX search_shard_live ON search_shard (repository_id, level, created_at) WHERE retired_at IS NULL;
CREATE INDEX search_shard_retired ON search_shard (retired_at) WHERE retired_at IS NOT NULL;

-- Atomic pointer from an indexed main commit and its root_tree_id to the ordered set of live
-- shard IDs and tombstone blob ID.
CREATE TABLE search_generation (
    repository_id     bigint      NOT NULL,
    generation_id     bigint      NOT NULL,
    commit_id         bytea       NOT NULL,
    root_tree_id      bytea       NOT NULL,
    shard_ids         bytea[]     NOT NULL,
    tombstone_blob_id bytea       NOT NULL,
    doc_count         bigint      NOT NULL DEFAULT 0,
    shard_bytes       bigint      NOT NULL DEFAULT 0,
    checkpoint        boolean     NOT NULL DEFAULT false,
    created_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (repository_id, generation_id)
);
CREATE INDEX search_generation_tree ON search_generation (repository_id, root_tree_id, generation_id DESC);
CREATE INDEX search_generation_commit ON search_generation (repository_id, commit_id, generation_id DESC);

-- Per-repository indexing cursor tracking the latest committed generation.
CREATE TABLE search_cursor (
    repository_id bigint      PRIMARY KEY,
    generation_id bigint      NOT NULL DEFAULT 0,
    commit_id     bytea       NOT NULL,
    root_tree_id  bytea       NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now()
);
