package dev.notify;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

import com.jayway.jsonpath.JsonPath;
import org.awaitility.core.ThrowingRunnable;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureRestTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.web.servlet.client.RestTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The whole service with a real Kafka, PostgreSQL and mail server. Failures are real too: the
 * servers are frozen or told to refuse. Attempts are at 0, 0.5, 1.5 and 3.5 seconds.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
		properties = { "management.server.port=0", "notify.retry.attempts=4", "notify.retry.delay=500",
				"notify.retry.multiplier=2", "spring.mail.properties.mail.smtp.timeout=500",
				"spring.mail.properties.mail.smtp.connectiontimeout=500" })
@AutoConfigureRestTestClient
class NotificationTests {

	private static final Map<String, String> ORDER = Map.of("orderId", "A-17", "name", "Asha", "carrier", "DTDC");

	@Autowired
	RestTestClient http;

	@Autowired
	JdbcTemplate jdbc;

	@Autowired
	KafkaTemplate<String, String> kafka;

	@Autowired
	KafkaListenerEndpointRegistry listeners;

	@Autowired
	KafkaContainer kafkaContainer;

	@Autowired
	GenericContainer<?> mailContainer;

	Mailbox mailbox;

	/** New for each test, so tests cannot see each other's emails. */
	String user;

	String address;

	@BeforeEach
	void createUser() {
		mailbox = new Mailbox(mailContainer.getHost(), mailContainer.getMappedPort(8025));
		mailbox.acceptRecipients();
		user = "user-" + UUID.randomUUID();
		address = user + "@example.com";
		savePreferences(List.of());
	}

	@Test
	void eventBecomesAnEmail() {
		UUID id = accept("e1-" + user, ORDER);

		eventually(() -> assertThat(status(id)).isEqualTo("SENT"));
		assertThat(mailbox.subjects(address)).containsExactly("Your order A-17 is on its way");
		assertThat(mailbox.html(address)).contains("Hello Asha", "<strong>A-17</strong>", "DTDC");
		assertThat(mailbox.messageId(address)).isEqualTo(id + "@notify.example");
		http.get().uri("/api/notifications?eventId=e1-" + user).exchange().expectBody()
			.jsonPath("$.attempts").isEqualTo(1)
			.jsonPath("$.lastError").isEmpty()
			.jsonPath("$.finishedAt").isNotEmpty();
	}

	@Test
	void sameEventSentManyTimesAtOnceGivesOneEmail() throws Exception {
		Callable<UUID> request = () -> accept("e2-" + user, ORDER);
		try (var threads = Executors.newFixedThreadPool(20)) {
			var answers = threads.invokeAll(Stream.generate(() -> request).limit(50).toList());
			assertThat(answers).extracting(answer -> answer.get()).containsOnly(answers.getFirst().get());
		}
		expectOnlyOneEmailAfterEverythingIsHandled();
	}

	@Test
	void sameKafkaMessageDeliveredManyTimesGivesOneEmail() {
		UUID id = accept("e3-" + user, ORDER);
		// Different keys spread the copies over all partitions, so they are handled at the same time.
		for (int i = 0; i < 30; i++) {
			kafka.send("notifications", "key-" + i, id.toString());
		}
		eventually(() -> assertThat(status(id)).isEqualTo("SENT"));
		expectOnlyOneEmailAfterEverythingIsHandled();
	}

	@Test
	void eventIdCannotBeReusedForSomethingElse() {
		accept("e4-" + user, ORDER);
		post("e4-" + user, user, "order-shipped", Map.of("orderId", "B", "name", "Asha", "carrier", "DTDC"))
			.expectStatus().isEqualTo(409);
	}

	@Test
	void mutedTypeIsSkippedAndOthersStillArrive() {
		savePreferences(List.of("order-shipped"));
		UUID muted = accept("e5-" + user, ORDER);
		eventually(() -> assertThat(status(muted)).isEqualTo("SKIPPED"));

		post("e6-" + user, user, "password-changed", Map.of("name", "Asha")).expectStatus().isAccepted();
		eventually(() -> assertThat(mailbox.subjects(address)).containsExactly("Your password was changed"));
	}

	@Test
	void shortMailServerOutageOnlyDelaysEmails() {
		var docker = mailContainer.getDockerClient();
		docker.pauseContainerCmd(mailContainer.getContainerId()).exec();
		List<UUID> ids = new ArrayList<>();
		try {
			for (int i = 0; i < 3; i++) {
				ids.add(accept("e7-" + i + user, ORDER));
			}
			eventually(() -> assertThat(ids).allSatisfy(id -> assertThat(attempts(id)).isPositive()));
		}
		finally {
			docker.unpauseContainerCmd(mailContainer.getContainerId()).exec();
		}
		eventually(() -> assertThat(ids).allSatisfy(id -> assertThat(status(id)).isEqualTo("SENT")));
		assertThat(mailbox.subjects(address)).hasSize(3);
	}

	@Test
	void longOutageEndsInTheDeadLettersAndReplaySendsOnce() {
		mailbox.refuseRecipients(451);   // "try again later", every time
		UUID id = accept("e8-" + user, ORDER);
		eventually(() -> assertThat(status(id)).isEqualTo("FAILED"));
		assertThat(attempts(id)).isEqualTo(4);
		http.get().uri("/api/notifications?status=FAILED").exchange().expectBody(String.class)
			.value(body -> assertThat(JsonPath.<List<String>>read(body, "$[*].id")).contains(id.toString()));
		assertThat(mailbox.subjects(address)).isEmpty();

		mailbox.acceptRecipients();
		http.post().uri("/api/notifications/{id}/replay", id).exchange().expectStatus().isAccepted();
		eventually(() -> assertThat(status(id)).isEqualTo("SENT"));
		http.post().uri("/api/notifications/{id}/replay", id).exchange().expectStatus().isEqualTo(409);
		expectOnlyOneEmailAfterEverythingIsHandled();
	}

	@Test
	void refusedAddressIsNotTriedAgain() {
		mailbox.refuseRecipients(550);   // "no such user"
		UUID id = accept("e9-" + user, ORDER);
		eventually(() -> assertThat(status(id)).isEqualTo("FAILED"));
		assertThat(attempts(id)).isEqualTo(1);
	}

	@Test
	void restartedConsumerContinuesWhereItStopped() {
		List<UUID> ids = new ArrayList<>();
		for (int i = 0; i < 60; i++) {
			ids.add(accept("e10-" + i + user, ORDER));
			if (i == 20) {
				listeners.getListenerContainers().forEach(MessageListenerContainer::stop);
			}
		}
		assertThat(ids).anySatisfy(id -> assertThat(status(id)).isEqualTo("PENDING"));

		listeners.getListenerContainers().forEach(MessageListenerContainer::start);
		eventually(() -> assertThat(ids).allSatisfy(id -> assertThat(status(id)).isEqualTo("SENT")));
		assertThat(mailbox.subjects(address)).hasSize(60);
	}

	@Test
	void eventsAreAcceptedWhileKafkaIsDown() {
		var docker = kafkaContainer.getDockerClient();
		docker.pauseContainerCmd(kafkaContainer.getContainerId()).exec();
		UUID id;
		try {
			id = accept("e11-" + user, ORDER);
			assertThat(status(id)).isEqualTo("PENDING");
		}
		finally {
			docker.unpauseContainerCmd(kafkaContainer.getContainerId()).exec();
		}
		eventually(() -> assertThat(status(id)).isEqualTo("SENT"));
		assertThat(jdbc.queryForObject("select count(*) from outbox where notification_id = ?", Integer.class, id))
			.isZero();
		expectOnlyOneEmailAfterEverythingIsHandled();
	}

	@Test
	void eventsThatCouldNeverBeSentAreRefused() {
		post("x1-" + user, user, "no-such-type", ORDER).expectStatus().isBadRequest();
		post("x2-" + user, user, "order-shipped", Map.of("orderId", "A")).expectStatus().isBadRequest();
		post("x3-" + user, "nobody", "order-shipped", ORDER).expectStatus().isEqualTo(422);
		post("", user, "order-shipped", ORDER).expectStatus().isBadRequest();
		http.put().uri("/api/users/x").body(Map.of("email", "not an address", "mutedTypes", List.of())).exchange()
			.expectStatus().isBadRequest();
		http.put().uri("/api/users/x").body(Map.of("email", "a@example.com", "mutedTypes", List.of("typo"))).exchange()
			.expectStatus().isBadRequest();
		assertThat(jdbc.queryForObject("select count(*) from notifications where user_id = ?", Integer.class, user))
			.isZero();
	}

	/**
	 * Sends a marker through each partition. It skips the outbox, so it cannot arrive early by
	 * another way. Partitions are read in order: once the markers are sent, every copy is done.
	 */
	private void expectOnlyOneEmailAfterEverythingIsHandled() {
		for (int partition = 0; partition < 3; partition++) {
			UUID marker = jdbc.queryForObject("""
					insert into notifications (event_id, user_id, type, data)
					values (?, ?, 'password-changed', '{"name": "Marker"}') returning id""", UUID.class,
					"marker-" + partition + user, user);
			kafka.send("notifications", partition, "marker", marker.toString());
			eventually(() -> assertThat(status(marker)).isEqualTo("SENT"));
		}
		assertThat(mailbox.subjects(address)).filteredOn(subject -> subject.contains("A-17")).hasSize(1);
	}

	private void savePreferences(List<String> mutedTypes) {
		http.put().uri("/api/users/{id}", user).body(Map.of("email", address, "mutedTypes", mutedTypes)).exchange()
			.expectStatus().isOk();
	}

	private UUID accept(String eventId, Map<String, String> data) {
		String body = post(eventId, user, "order-shipped", data).expectStatus().isAccepted()
			.expectBody(String.class).returnResult().getResponseBody();
		return UUID.fromString(JsonPath.read(body, "$.notificationId"));
	}

	private RestTestClient.ResponseSpec post(String eventId, String userId, String type, Map<String, String> data) {
		return http.post().uri("/api/events")
			.body(Map.of("eventId", eventId, "userId", userId, "type", type, "data", data)).exchange();
	}

	private String status(UUID id) {
		return jdbc.queryForObject("select status from notifications where id = ?", String.class, id);
	}

	private int attempts(UUID id) {
		return jdbc.queryForObject("select attempts from notifications where id = ?", Integer.class, id);
	}

	private static void eventually(ThrowingRunnable check) {
		await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).untilAsserted(check);
	}

}
