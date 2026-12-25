-- Drop index "outbox_queue" from table: "outbox"
DROP INDEX `outbox_queue`;
-- Create "storemark" table
CREATE TABLE `storemark` (`id` uuid NOT NULL, `format` integer NOT NULL, `app` text NOT NULL, `payday` text NOT NULL, `date_migrated` datetime NULL, `date_created` datetime NULL, PRIMARY KEY (`id`));
