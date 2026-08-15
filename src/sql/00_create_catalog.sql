-- Run once as a metastore admin. DAB creates schemas and volumes inside this catalog.
CREATE CATALOG IF NOT EXISTS engie_ercot
COMMENT 'BESS operational and financial modeling — ERCOT primary market';

CREATE CATALOG IF NOT EXISTS engie_ercot_dev
COMMENT 'Dev catalog for the ERCOT BESS platform';
