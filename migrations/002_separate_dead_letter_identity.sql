-- Quarantined records already have their own durable identity in dead_letter_events.
DELETE FROM processed_events WHERE outcome = 'dead_letter';
