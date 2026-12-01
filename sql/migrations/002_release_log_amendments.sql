-- Records that a release was re-marked by the vendor and re-applied at a new pin. New installs get these from 01_ops_tables.sql.
ALTER TABLE ${catalog}.ops.release_log ADD COLUMNS (
  amendment_count  INT       COMMENT 'How many times the vendor re-marked this release and it was re-applied',
  amended_from_pin BIGINT    COMMENT 'Source pin the release was applied at before the latest amendment',
  amended_at       TIMESTAMP COMMENT 'When the latest amendment started'
);
