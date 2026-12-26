package dev.notify.delivery;

import java.util.UUID;

import dev.notify.Notification;
import dev.notify.Notification.Status;
import dev.notify.NotificationRepository;
import dev.notify.Recipient;
import dev.notify.RecipientRepository;
import dev.notify.Templates;
import dev.notify.delivery.Mailer.RefusedException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Reads notification ids from Kafka and sends the emails. Kafka may deliver a message more than
 * once, so the status in the database decides whether there is still something to do.
 */
@Component
class Delivery {

	private static final Logger log = LoggerFactory.getLogger(Delivery.class);

	private final NotificationRepository notifications;

	private final RecipientRepository recipients;

	private final Templates templates;

	private final Mailer mailer;

	private final TransactionTemplate transaction;

	Delivery(NotificationRepository notifications, RecipientRepository recipients, Templates templates, Mailer mailer,
			TransactionTemplate transaction) {
		this.notifications = notifications;
		this.recipients = recipients;
		this.templates = templates;
		this.mailer = mailer;
		this.transaction = transaction;
	}

	/**
	 * A failed message moves to a retry topic and waits there, so it does not hold up the ones
	 * behind it. After the last attempt it goes to the dead-letter topic.
	 */
	@RetryableTopic(attempts = "${notify.retry.attempts}",
			backOff = @BackOff(delayString = "${notify.retry.delay}", multiplierString = "${notify.retry.multiplier}",
					maxDelayString = "${notify.retry.max-delay}"),
			exclude = RefusedException.class, traversingCauses = "true", numPartitions = "3",
			topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
	@KafkaListener(topics = "${notify.topic}", concurrency = "3")
	void deliver(String message) {
		UUID id = UUID.fromString(message);
		try {
			transaction.executeWithoutResult(status -> notifications.lock(id).ifPresent(this::send));
		}
		catch (RuntimeException ex) {
			log.warn("Attempt failed notificationId={} reason={}", id, ex.getMessage());
			recordFailure(id, ex);
			throw ex;
		}
	}

	@DltHandler
	void giveUp(String message) {
		log.error("Gave up notificationId={}", message);
		notifications.giveUp(UUID.fromString(message));
	}

	/**
	 * Runs while the row is locked. Two copies of a message cannot both find it unsent: the
	 * second waits here for the first, then sees that it was sent.
	 */
	private void send(Notification notification) {
		if (notification.status().isFinal()) {
			log.info("Already handled notificationId={} status={}", notification.id(), notification.status());
			return;
		}
		Recipient recipient = recipients.find(notification.userId()).orElseThrow();
		if (recipient.mutedTypes().contains(notification.type())) {
			notifications.finish(notification.id(), Status.SKIPPED);
			return;
		}
		mailer.send(notification.id(), recipient.email(),
				templates.render(notification.type(), notification.data()));
		// A crash between these two lines is the one gap that can cause a second email.
		notifications.finish(notification.id(), Status.SENT);
	}

	private void recordFailure(UUID id, RuntimeException failure) {
		try {
			notifications.addFailedAttempt(id, failure.getMessage());
		}
		catch (DataAccessException ex) {
			failure.addSuppressed(ex);   // the database may be the thing that failed
		}
	}

}
