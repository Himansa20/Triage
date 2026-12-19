
BEGIN;

ALTER TABLE tickets
DROP CONSTRAINT tickets_status_check;

UPDATE tickets
SET status = 'IN_PROGRESS'
WHERE status = 'In_PROGRESS';

ALTER TABLE tickets
ADD CONSTRAINT tickets_status_check
CHECK (
    status IN (
        'OPEN',
        'IN_PROGRESS',
        'PENDING',
        'RESOLVED',
        'CLOSED'
    )
);

COMMIT;
