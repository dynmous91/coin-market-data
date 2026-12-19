-- Login accounts for local development. Production accounts and passwords come from its
-- secret store. Permissions are attached to the groups by the migrations.
CREATE ROLE market_recorder NOLOGIN;
CREATE ROLE market_history_reader NOLOGIN;
CREATE ROLE recorder LOGIN PASSWORD 'local-recorder' IN ROLE market_recorder;
CREATE ROLE history LOGIN PASSWORD 'local-history' IN ROLE market_history_reader;
