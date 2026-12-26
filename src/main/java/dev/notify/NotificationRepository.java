package dev.notify;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import dev.notify.Notification.Status;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class NotificationRepository {

	private final JdbcClient jdbc;

	private final JsonMapper json;

	NotificationRepository(JdbcClient jdbc, JsonMapper json) {
		this.jdbc = jdbc;
		this.json = json;
	}

	/**
	 * Saves the notification together with its outbox message.
	 * @return empty if there already is a notification for this event
	 */
	@Transactional
	public Optional<Notification> accept(String eventId, String userId, String type, Map<String, String> data) {
		Optional<Notification> created = jdbc.sql("""
				insert into notifications (event_id, user_id, type, data) values (?, ?, ?, ?::jsonb)
				on conflict (event_id) do nothing returning *""")
			.params(eventId, userId, type, json.writeValueAsString(data))
			.query(this::notification)
			.optional();
		created.ifPresent(notification -> jdbc.sql("insert into outbox (notification_id) values (?)")
			.param(notification.id())
			.update());
		return created;
	}

	public Optional<Notification> find(UUID id) {
		return jdbc.sql("select * from notifications where id = ?").param(id).query(this::notification).optional();
	}

	public Optional<Notification> findByEvent(String eventId) {
		return jdbc.sql("select * from notifications where event_id = ?")
			.param(eventId)
			.query(this::notification)
			.optional();
	}

	public List<Notification> findByStatus(Status status, int limit) {
		return jdbc.sql("select * from notifications where status = ? order by created_at limit ?")
			.params(status.name(), limit)
			.query(this::notification)
			.list();
	}

	/** Makes any other delivery of the same notification wait until this transaction ends. */
	public Optional<Notification> lock(UUID id) {
		return jdbc.sql("select * from notifications where id = ? for update")
			.param(id)
			.query(this::notification)
			.optional();
	}

	public void finish(UUID id, Status status) {
		jdbc.sql("""
				update notifications
				set status = ?, attempts = attempts + ?, last_error = null, finished_at = now() where id = ?""")
			.params(status.name(), status == Status.SENT ? 1 : 0, id)
			.update();
	}

	public void addFailedAttempt(UUID id, String error) {
		jdbc.sql("update notifications set attempts = attempts + 1, last_error = ? where id = ?")
			.params(error, id)
			.update();
	}

	/** Does nothing if it was sent after all. */
	public void giveUp(UUID id) {
		jdbc.sql("update notifications set status = 'FAILED', finished_at = now() where id = ? and status = 'PENDING'")
			.param(id)
			.update();
	}

	/**
	 * Sends failed notifications through the outbox again, with a full set of attempts.
	 * @param id the one to replay, or null for all of them
	 * @return how many
	 */
	public int replay(UUID id) {
		return jdbc.sql("""
				with replayed as (
				    update notifications set status = 'PENDING', finished_at = null
				    where status = 'FAILED' and (:id::uuid is null or id = :id::uuid) returning id
				)
				insert into outbox (notification_id) select id from replayed""").param("id", id).update();
	}

	private Notification notification(ResultSet row, int number) throws SQLException {
		Timestamp finishedAt = row.getTimestamp("finished_at");
		return new Notification(row.getObject("id", UUID.class), row.getString("event_id"), row.getString("user_id"),
				row.getString("type"), json.readValue(row.getString("data"), new TypeReference<Map<String, String>>() {
				}), Status.valueOf(row.getString("status")), row.getInt("attempts"), row.getString("last_error"),
				row.getTimestamp("created_at").toInstant(), finishedAt == null ? null : finishedAt.toInstant());
	}

}
