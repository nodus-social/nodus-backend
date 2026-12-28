-- Place metadata, event windows and attendance for statuses.
--
-- A status may name a place and/or carry an event window. The place is one small JSON
-- object (`name`, optional `latitude`/`longitude`/`url`) so the wire shape and the stored
-- shape cannot drift; the event window is two timestamps so Postgres can enforce that an
-- end never precedes its start. Attendance is one row per account per status, replaced
-- when the reader changes their answer and deleted when they clear it.
ALTER TABLE status
    ADD COLUMN IF NOT EXISTS place jsonb,
    ADD COLUMN IF NOT EXISTS event_start_time timestamptz,
    ADD COLUMN IF NOT EXISTS event_end_time timestamptz;

ALTER TABLE status
    ADD CONSTRAINT status_place_shape
    CHECK (place IS NULL OR (
        jsonb_typeof(place) = 'object'
        AND place ? 'name'
        AND jsonb_typeof(place->'name') = 'string'
        AND length(btrim(place->>'name')) > 0
    ));

ALTER TABLE status
    ADD CONSTRAINT status_event_window_valid
    CHECK (
        event_end_time IS NULL
        OR (event_start_time IS NOT NULL AND event_end_time >= event_start_time)
    );

CREATE TABLE status_attendance (
    status_id  text NOT NULL REFERENCES status (id) ON DELETE CASCADE,
    account_id text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    attendance text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (status_id, account_id),
    CONSTRAINT status_attendance_value_valid
        CHECK (attendance IN ('will_attend', 'might_attend', 'will_not_attend'))
);

CREATE INDEX status_attendance_status_idx ON status_attendance (status_id);
