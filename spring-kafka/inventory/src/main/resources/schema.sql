CREATE TABLE IF NOT EXISTS movement (
    sku VARCHAR(64) NOT NULL,
    movement_id VARCHAR(64) NOT NULL,
    delta INTEGER NOT NULL CHECK (delta <> 0),
    PRIMARY KEY (sku, movement_id)
);
