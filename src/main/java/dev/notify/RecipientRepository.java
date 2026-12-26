package dev.notify;

import java.util.List;
import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class RecipientRepository {

	private final JdbcClient jdbc;

	RecipientRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	public void save(Recipient recipient) {
		jdbc.sql("""
				insert into recipients (user_id, email, muted_types) values (?, ?, ?)
				on conflict (user_id) do update
				set email = excluded.email, muted_types = excluded.muted_types""")
			.params(recipient.userId(), recipient.email(), recipient.mutedTypes().toArray(String[]::new))
			.update();
	}

	public Optional<Recipient> find(String userId) {
		return jdbc.sql("select * from recipients where user_id = ?")
			.param(userId)
			.query((row, number) -> new Recipient(row.getString("user_id"), row.getString("email"),
					List.of((String[]) row.getArray("muted_types").getArray())))
			.optional();
	}

}
