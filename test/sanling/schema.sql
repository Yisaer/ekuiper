CREATE TABLE plc_messages (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    change_point_h_1 TEXT,
    change_point_h_2 TEXT,
    change_point_l_1 TEXT,
    change_point_l_2 TEXT,
    class_no         TEXT,
    employee_no      TEXT,
    line_no          TEXT,
    lot_kbn          TEXT,
    machine_no       TEXT,
    model_no         TEXT,
    parts_no         INTEGER,
    product_cd       TEXT,
    sample_ts_ms     BIGINT NOT NULL,
    shifts_no        TEXT,
    source_group     TEXT,
    source_node      TEXT,
    station_no       TEXT,
    status_no        TEXT,
    work_date        TEXT
);

CREATE INDEX idx_plc_messages_sample_ts_ms ON plc_messages (sample_ts_ms);
CREATE INDEX idx_plc_messages_machine_no ON plc_messages (machine_no);
CREATE INDEX idx_plc_messages_station_no ON plc_messages (station_no);
CREATE INDEX idx_plc_messages_model_no ON plc_messages (model_no);
CREATE INDEX idx_plc_messages_product_cd ON plc_messages (product_cd);
