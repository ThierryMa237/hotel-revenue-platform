CREATE SCHEMA raw;
CREATE TABLE raw.bookings (
    booking_id INT PRIMARY KEY,
    payload JSONB not null,
    ingested_at TIMESTAMP DEFAULT NOW()
)