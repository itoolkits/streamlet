CREATE TABLE IF NOT EXISTS instances (
    id VARCHAR(191) NOT NULL PRIMARY KEY,
    svc_name VARCHAR(191) NOT NULL,
    address VARCHAR(512) NOT NULL DEFAULT '',
    rpc_addr VARCHAR(512) NOT NULL DEFAULT '',
    labels JSON NULL,
    updated_at BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    KEY idx_instances_service_status_updated (svc_name, status, updated_at)
);
