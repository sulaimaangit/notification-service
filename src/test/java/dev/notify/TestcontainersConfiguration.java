package dev.notify;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

	@Bean
	@ServiceConnection
	KafkaContainer kafkaContainer() {
		return new KafkaContainer(DockerImageName.parse("apache/kafka:4.2.2"));
	}

	@Bean
	@ServiceConnection
	PostgreSQLContainer postgresContainer() {
		return new PostgreSQLContainer(DockerImageName.parse("postgres:18-alpine"));
	}

	/** Chaos lets a test choose how the mail server answers. */
	@Bean
	GenericContainer<?> mailContainer() {
		return new GenericContainer<>(DockerImageName.parse("axllent/mailpit:v1.35.1")).withExposedPorts(1025, 8025)
			.withEnv("MP_ENABLE_CHAOS", "true");
	}

	@Bean
	DynamicPropertyRegistrar mailServer(GenericContainer<?> mailContainer) {
		return registry -> {
			registry.add("spring.mail.host", mailContainer::getHost);
			registry.add("spring.mail.port", () -> mailContainer.getMappedPort(1025));
		};
	}

}
