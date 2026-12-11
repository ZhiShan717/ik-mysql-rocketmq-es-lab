SELECT id,name,category,price,sales,status,version FROM dish ORDER BY id;
SELECT event_id,dish_id,dish_version,status,attempts,msg_id,queue_id,queue_offset
FROM sync_outbox ORDER BY created_at,event_id;
SELECT attempt_id,event_id,dish_id,msg_id,reconsume_times,db_version,es_http_status,outcome,at_millis
FROM sync_consume_attempt ORDER BY attempt_id;
