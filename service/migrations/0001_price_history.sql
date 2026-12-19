-- Permanent price history. Nothing here is ever deleted.

CREATE TABLE quotation (
    id                   smallint PRIMARY KEY,
    exchange             text NOT NULL,
    pair                 text NOT NULL,
    liquidity_group      text NOT NULL,
    recording_started_at timestamptz,
    -- Every second before this moment was either recorded or is covered by a gap.
    recorded_through     timestamptz,
    UNIQUE (exchange, pair)
);

-- source: 1 live stream, 2 exchange one-second history, 3 exchange recent trades
CREATE TABLE price_1s (
    quotation_id smallint    NOT NULL REFERENCES quotation (id),
    second       timestamptz NOT NULL,
    open         numeric     NOT NULL CHECK (open > 0),
    high         numeric     NOT NULL CHECK (high >= open AND high >= close),
    low          numeric     NOT NULL CHECK (low > 0 AND low <= open AND low <= close),
    close        numeric     NOT NULL CHECK (close > 0),
    base_volume  numeric     NOT NULL CHECK (base_volume >= 0),
    trade_count  integer     NOT NULL CHECK (trade_count > 0),
    source       smallint    NOT NULL CHECK (source IN (1, 2, 3)),
    PRIMARY KEY (quotation_id, second)
) PARTITION BY RANGE (second);

-- detail: 1 built from one-second records, 2 the exchange's one-minute history
CREATE TABLE price_1m (
    quotation_id smallint    NOT NULL REFERENCES quotation (id),
    bucket       timestamptz NOT NULL,
    open         numeric     NOT NULL,
    high         numeric     NOT NULL,
    low          numeric     NOT NULL,
    close        numeric     NOT NULL,
    base_volume  numeric     NOT NULL,
    trade_count  integer, -- unknown when any part came from one-minute history
    detail       smallint    NOT NULL CHECK (detail IN (1, 2)),
    PRIMARY KEY (quotation_id, bucket)
);
CREATE TABLE price_1h (LIKE price_1m INCLUDING ALL);
CREATE TABLE price_1d (LIKE price_1m INCLUDING ALL);
ALTER TABLE price_1h ADD FOREIGN KEY (quotation_id) REFERENCES quotation (id);
ALTER TABLE price_1d ADD FOREIGN KEY (quotation_id) REFERENCES quotation (id);

CREATE TABLE recording_gap (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    quotation_id     smallint    NOT NULL REFERENCES quotation (id),
    started_at       timestamptz NOT NULL,
    ended_at         timestamptz NOT NULL,
    reason           text        NOT NULL,
    state            text        NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'repaired', 'permanent')),
    repaired_detail  text        CHECK (repaired_detail IN ('second', 'minute')),
    -- Progress of a long repair, so a restart continues instead of starting over.
    repaired_through timestamptz,
    attempts         integer     NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    last_error       text,
    CHECK (ended_at > started_at),
    UNIQUE (quotation_id, started_at, ended_at)
);
CREATE INDEX recording_gap_open ON recording_gap (next_attempt_at) WHERE state = 'open';

CREATE TABLE status_period (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    quotation_id smallint    NOT NULL REFERENCES quotation (id),
    status       text        NOT NULL,
    reason       text,
    started_at   timestamptz NOT NULL,
    ended_at     timestamptz,
    UNIQUE (quotation_id, started_at)
);
CREATE INDEX status_period_open ON status_period (quotation_id) WHERE ended_at IS NULL;

-- One row per quotation and day compared with the exchange's own history.
CREATE TABLE daily_check (
    quotation_id smallint    NOT NULL REFERENCES quotation (id),
    day          date        NOT NULL,
    differences  integer     NOT NULL,
    checked_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (quotation_id, day)
);

-- Creates monthly partitions from last month to `months_ahead` months from now. Runs with
-- its owner's rights so the recorder does not need permission to create tables.
CREATE FUNCTION ensure_price_partitions(months_ahead integer) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE
    month timestamp;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('ensure_price_partitions'));
    FOR i IN -1..months_ahead LOOP
        month := date_trunc('month', now() AT TIME ZONE 'UTC') + make_interval(months => i);
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF price_1s FOR VALUES FROM (%L) TO (%L)',
            'price_1s_' || to_char(month, 'YYYY_MM'),
            to_char(month, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(month + interval '1 month', 'YYYY-MM-DD') || ' 00:00:00+00'
        );
    END LOOP;
END $$;
SELECT ensure_price_partitions(3);

-- Least-privilege groups. Login accounts are granted membership outside migrations.
DO $$
BEGIN
    CREATE ROLE market_recorder NOLOGIN;
EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
END $$;
DO $$
BEGIN
    CREATE ROLE market_history_reader NOLOGIN;
EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
END $$;

GRANT SELECT, INSERT, UPDATE ON
    quotation, price_1s, price_1m, price_1h, price_1d, recording_gap, status_period, daily_check
    TO market_recorder;
GRANT SELECT ON
    quotation, price_1s, price_1m, price_1h, price_1d, recording_gap
    TO market_history_reader;
REVOKE ALL ON FUNCTION ensure_price_partitions(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ensure_price_partitions(integer) TO market_recorder;
