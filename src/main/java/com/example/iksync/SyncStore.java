package com.example.iksync;

import java.util.List;
import java.util.Map;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import static com.example.iksync.Models.*;

@Repository
public class SyncStore {
    private final JdbcTemplate jdbc;

    public SyncStore(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public Dish find(String id, boolean lock) {
        List<Dish> rows = jdbc.query("SELECT * FROM dish WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                (r, n) -> new Dish(r.getString("id"), r.getString("name"), r.getString("category"),
                        r.getBigDecimal("price"), r.getInt("sales"), r.getString("status"), r.getLong("version")), id);
        return rows.isEmpty() ? null : rows.get(0);
    }

    public void insert(Dish dish) {
        jdbc.update("INSERT INTO dish(id,name,category,price,sales,status,version) VALUES(?,?,?,?,?,?,?)",
                dish.id(), dish.name(), dish.category(), dish.price(), dish.sales(), dish.status(), dish.version());
    }

    public void update(Dish dish) {
        jdbc.update("UPDATE dish SET name=?,category=?,price=?,sales=?,status=?,version=? WHERE id=?",
                dish.name(), dish.category(), dish.price(), dish.sales(), dish.status(), dish.version(), dish.id());
    }

    public void enqueue(ChangeEvent event) {
        jdbc.update("INSERT INTO sync_outbox(event_id,dish_id,dish_version) VALUES(?,?,?)",
                event.eventId(), event.dishId(), event.version());
    }

    public List<Pending> pending() {
        return jdbc.query("""
                SELECT event_id,dish_id,dish_version,attempts FROM sync_outbox
                WHERE status='PENDING' AND next_retry_at<=CURRENT_TIMESTAMP(3)
                ORDER BY created_at,event_id LIMIT 10
                """, (r, n) -> new Pending(r.getString(1), r.getString(2), r.getLong(3), r.getInt(4)));
    }

    public void sent(Pending row, SendResult sent) {
        jdbc.update("""
                UPDATE sync_outbox SET status='SENT',attempts=attempts+1,last_error=NULL,
                msg_id=?,queue_id=?,queue_offset=?,sent_at=CURRENT_TIMESTAMP(3)
                WHERE event_id=? AND status='PENDING'
                """, sent.getMsgId(), sent.getMessageQueue().getQueueId(), sent.getQueueOffset(), row.eventId());
    }

    public void sendFailed(Pending row, Exception failure) {
        int delaySeconds = Math.min(30, 2 * (row.attempts() + 1));
        jdbc.update("""
                UPDATE sync_outbox SET attempts=attempts+1,last_error=?,
                next_retry_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL ? SECOND)
                WHERE event_id=? AND status='PENDING'
                """, errorText(failure), delaySeconds, row.eventId());
    }

    public void attempt(ChangeEvent event, MessageExt message, Long dbVersion, Integer httpStatus,
                        String outcome, Exception failure) {
        jdbc.update("""
                INSERT INTO sync_consume_attempt(event_id,dish_id,source,msg_id,message_key,topic,
                queue_id,queue_offset,reconsume_times,db_version,es_http_status,outcome,error_text,at_millis)
                VALUES(?,?,'MQ',?,?,?,?,?,?,?,?,?,?,?)
                """, event == null ? null : event.eventId(), event == null ? null : event.dishId(),
                message.getMsgId(), message.getKeys(), message.getTopic(), message.getQueueId(),
                message.getQueueOffset(), message.getReconsumeTimes(), dbVersion, httpStatus, outcome,
                failure == null ? null : errorText(failure), System.currentTimeMillis());
    }

    public List<Map<String, Object>> outbox(String id) {
        return jdbc.queryForList("""
                SELECT event_id AS eventId,dish_id AS dishId,dish_version AS dishVersion,status,attempts,
                next_retry_at AS nextRetryAt,last_error AS lastError,msg_id AS msgId,
                queue_id AS queueId,queue_offset AS queueOffset
                FROM sync_outbox WHERE dish_id=? ORDER BY dish_version
                """, id);
    }

    public List<Map<String, Object>> attempts(String id) {
        return jdbc.queryForList("""
                SELECT attempt_id AS attemptId,event_id AS eventId,dish_id AS dishId,source,
                msg_id AS msgId,message_key AS messageKey,topic,queue_id AS queueId,queue_offset AS queueOffset,
                reconsume_times AS reconsumeTimes,db_version AS dbVersion,es_http_status AS esHttpStatus,
                outcome,error_text AS error,at_millis AS atMillis
                FROM sync_consume_attempt WHERE dish_id=? ORDER BY attempt_id
                """, id);
    }

    public int ping() { return jdbc.queryForObject("SELECT 1", Integer.class); }
}
