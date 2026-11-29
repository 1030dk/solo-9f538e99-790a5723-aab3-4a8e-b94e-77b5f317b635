-- 部署日志及报表转存相关表结构
-- 所有“字节”口径统一为 UTF-8 编码后的真实字节数（octet_length）。

-- 1. 部署日志主表（维护对象：可追加 / 更正 / 删除）
CREATE TABLE IF NOT EXISTS deploy_log (
    seq         BIGSERIAL PRIMARY KEY,          -- 全局流水号，报表按它翻页
    source      TEXT NOT NULL,                  -- 来源（主机/服务/流水线）
    level       TEXT NOT NULL DEFAULT 'INFO',   -- 级别
    body        TEXT NOT NULL,                  -- 日志正文
    body_bytes  INTEGER NOT NULL GENERATED ALWAYS AS (octet_length(body)) STORED,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 2. 报表登记：每份打开的长读事务对应一行
CREATE TABLE IF NOT EXISTS report (
    report_id       UUID PRIMARY KEY,
    opened_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at       TIMESTAMPTZ,
    status          TEXT NOT NULL DEFAULT 'open'
                    CHECK (status IN ('open','archived','abandoned')),
    -- 长事务的服务端进程号，供“独立连接确认事务已结束”核对
    reader_pid      INTEGER,
    snapshot_xmin   BIGINT,
    last_seq        BIGINT NOT NULL DEFAULT 0, -- 已交付给值班员/转存的最后流水号
    archived_dump_id UUID
);

-- 3. 数据库暂存区：转存先落这里（与成品分区物理隔离、可整批回滚）
CREATE TABLE IF NOT EXISTS dump_staging (
    id          BIGSERIAL PRIMARY KEY,
    report_id   UUID NOT NULL,
    seq         BIGINT NOT NULL,
    source      TEXT NOT NULL,
    level       TEXT NOT NULL,
    body        TEXT NOT NULL,
    body_bytes  INTEGER NOT NULL,
    staged_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (report_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_dump_staging_report ON dump_staging(report_id);

-- 4. 成品区：报表归档（报表内一条日志一行，幂等）
CREATE TABLE IF NOT EXISTS report_archive (
    id          BIGSERIAL PRIMARY KEY,
    report_id   UUID NOT NULL,
    seq         BIGINT NOT NULL,
    source      TEXT NOT NULL,
    level       TEXT NOT NULL,
    body        TEXT NOT NULL,
    body_bytes  INTEGER NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (report_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_report_archive_report ON report_archive(report_id);

-- 5. 每次转存的台账（目标介质、字节预算、实际用量、清理结果）
CREATE TABLE IF NOT EXISTS dump_job (
    dump_id             UUID PRIMARY KEY,
    report_id           UUID NOT NULL REFERENCES report(report_id),
    target              TEXT NOT NULL CHECK (target IN ('database','local_volume')),
    db_staging_limit    INTEGER,
    local_volume_limit  INTEGER,
    rows_copied         INTEGER NOT NULL DEFAULT 0,
    new_bytes           BIGINT NOT NULL DEFAULT 0,
    staging_peak_bytes  BIGINT,
    local_peak_bytes    BIGINT,
    status              TEXT NOT NULL CHECK (status IN ('running','committed','failed','cleaned')),
    failure_reason      TEXT,
    local_path          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ
);

-- 6. 主表清理台账：每笔“按转存成品核对后批量删除 deploy_log”的请求留痕，
--    服务重启后仍可在 /maintenance/purges 与 /docs 核查每一批的处置结果。
CREATE TABLE IF NOT EXISTS purge_job (
    purge_id        UUID PRIMARY KEY,
    dump_id         UUID NOT NULL,                 -- 依据的“已完成转存”编号
    target          TEXT NOT NULL CHECK (target IN ('database','local_volume')),
    requested_seqs  BIGINT NOT NULL,               -- 请求的流水号个数（<=100）
    deleted_seqs    BIGINT NOT NULL DEFAULT 0,     -- 实际删除个数（拒绝批为 0）
    status          TEXT NOT NULL CHECK (status IN ('rejected','committed')),
    reject_reason   TEXT,                          -- 整批拒绝原因（通过时为 NULL）
    detail          JSONB NOT NULL DEFAULT '[]',   -- 逐条/分类核对明细
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_purge_job_dump ON purge_job(dump_id);
