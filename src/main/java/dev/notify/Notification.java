package dev.notify;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/** @param data the values for the template */
public record Notification(UUID id, String eventId, String userId, String type, Map<String, String> data, Status status,
		int attempts, String lastError, Instant createdAt, Instant finishedAt) {

	public enum Status {

		/** Accepted, and not sent yet. It may be waiting for another attempt. */
		PENDING,
		SENT,
		/** The user has muted this type. */
		SKIPPED,
		/** Given up after the last attempt. Can be replayed. */
		FAILED;

		public boolean isFinal() {
			return this == SENT || this == SKIPPED;
		}

	}

}
