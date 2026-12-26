package dev.notify.delivery;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Moves messages from the outbox table to Kafka. A row is deleted only after Kafka confirmed
 * the message. A crash in between sends it again, which the consumer notices.
 */
@Component
class OutboxRelay {

	private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

	private static final int BATCH = 200;

	private final JdbcClient jdbc;

	private final TransactionTemplate transaction;

	private final KafkaTemplate<String, String> kafka;

	private final String topic;

	OutboxRelay(JdbcClient jdbc, TransactionTemplate transaction, KafkaTemplate<String, String> kafka,
			@Value("${notify.topic}") String topic) {
		this.jdbc = jdbc;
		this.transaction = transaction;
		this.kafka = kafka;
		this.topic = topic;
	}

	@Scheduled(fixedDelayString = "${notify.outbox-interval}")
	void publishAll() {
		try {
			while (transaction.execute(status -> publishBatch()) == BATCH) {
				// more may be waiting
			}
		}
		catch (RuntimeException ex) {
			// Kafka or the database is not answering. The rows are still there for the next run.
			log.warn("Could not publish the outbox, will try again: {}", ex.getMessage());
		}
	}

	private int publishBatch() {
		// Rows that another instance is publishing right now are skipped.
		List<Message> messages = jdbc.sql("""
				select o.id, o.notification_id, n.user_id
				from outbox o join notifications n on n.id = o.notification_id
				order by o.id limit ? for update of o skip locked""").param(BATCH).query(Message.class).list();
		if (messages.isEmpty()) {
			return 0;
		}
		// The key keeps the notifications of one user in order, as long as none needs a retry.
		var sent = messages.stream()
			.map(message -> kafka.send(topic, message.userId(), message.notificationId().toString()))
			.toArray(CompletableFuture[]::new);
		CompletableFuture.allOf(sent).join();   // an exception here undoes the transaction
		jdbc.sql("delete from outbox where id = any (?)")
			.param(messages.stream().map(Message::id).toArray(Long[]::new))
			.update();
		return messages.size();
	}

	private record Message(long id, UUID notificationId, String userId) {
	}

}
