CREATE TABLE IF NOT EXISTS dish (
  id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  name VARCHAR(200) NOT NULL,
  category VARCHAR(80) NOT NULL,
  price DECIMAL(10,2) NOT NULL,
  sales INT NOT NULL,
  status VARCHAR(20) NOT NULL,
  version BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS sync_outbox (
  event_id VARCHAR(36) PRIMARY KEY,
  dish_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  dish_version BIGINT NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempts INT NOT NULL DEFAULT 0,
  next_retry_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  last_error VARCHAR(2000),
  msg_id VARCHAR(128),
  queue_id INT,
  queue_offset BIGINT,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  sent_at DATETIME(3),
  UNIQUE KEY uq_dish_version (dish_id, dish_version),
  KEY ix_pending (status, next_retry_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS sync_consume_attempt (
  attempt_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  event_id VARCHAR(36),
  dish_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  source VARCHAR(8) NOT NULL,
  msg_id VARCHAR(128) NOT NULL,
  message_key VARCHAR(256),
  topic VARCHAR(255) NOT NULL,
  queue_id INT NOT NULL,
  queue_offset BIGINT NOT NULL,
  reconsume_times INT NOT NULL,
  db_version BIGINT,
  es_http_status INT,
  outcome VARCHAR(32) NOT NULL,
  error_text VARCHAR(2000),
  at_millis BIGINT NOT NULL,
  KEY ix_dish_attempt (dish_id, attempt_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
