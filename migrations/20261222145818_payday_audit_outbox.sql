-- Add column "caller_id" to table: "audit"
ALTER TABLE `audit` ADD COLUMN `caller_id` uuid NULL;
-- Add column "caller_tenant_id" to table: "audit"
ALTER TABLE `audit` ADD COLUMN `caller_tenant_id` uuid NULL;
-- Add column "presence" to table: "audit"
ALTER TABLE `audit` ADD COLUMN `presence` text NULL;
-- Add column "reason" to table: "audit"
ALTER TABLE `audit` ADD COLUMN `reason` text NULL;
-- Add column "routes" to table: "outbox"
ALTER TABLE `outbox` ADD COLUMN `routes` blob NULL;
-- Add column "signal" to table: "outbox"
ALTER TABLE `outbox` ADD COLUMN `signal` blob NULL;
