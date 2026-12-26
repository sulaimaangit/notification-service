package dev.notify.api;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import dev.notify.Notification;
import dev.notify.Notification.Status;
import dev.notify.NotificationRepository;
import dev.notify.RecipientRepository;
import dev.notify.Templates;
import dev.notify.Templates.InvalidDataException;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
class EventController {

	private final NotificationRepository notifications;

	private final RecipientRepository recipients;

	private final Templates templates;

	EventController(NotificationRepository notifications, RecipientRepository recipients, Templates templates) {
		this.notifications = notifications;
		this.recipients = recipients;
		this.templates = templates;
	}

	/**
	 * 202 means the event is stored and will be handled, even if Kafka and the mail server are
	 * down right now. Anything that can never be sent is refused here, not after accepting it.
	 */
	@PostMapping("/api/events")
	@ResponseStatus(HttpStatus.ACCEPTED)
	Accepted accept(@Valid @RequestBody Event event) {
		templates.render(event.type(), event.data());
		if (recipients.find(event.userId()).isEmpty()) {
			throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT, "There is no user " + event.userId());
		}
		Optional<Notification> created = notifications.accept(event.eventId(), event.userId(), event.type(),
				event.data());
		return created.map(notification -> new Accepted(notification.id(), notification.status(), false))
			.orElseGet(() -> repeat(event));
	}

	private Accepted repeat(Event event) {
		Notification earlier = notifications.findByEvent(event.eventId()).orElseThrow();
		if (!event.matches(earlier)) {
			throw new ResponseStatusException(HttpStatus.CONFLICT,
					"The eventId " + event.eventId() + " was used for a different event");
		}
		return new Accepted(earlier.id(), earlier.status(), true);
	}

	@ExceptionHandler
	ProblemDetail invalid(InvalidDataException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
	}

	/** @param eventId chosen by the sender, and the same when it sends an event again */
	record Event(@NotBlank @Size(max = 80) String eventId, @NotBlank @Size(max = 80) String userId,
			@NotBlank String type,
			@NotNull @Size(max = 20) Map<@Size(max = 40) String, @NotNull @Size(max = 500) String> data) {

		boolean matches(Notification earlier) {
			return userId.equals(earlier.userId()) && type.equals(earlier.type()) && data.equals(earlier.data());
		}

	}

	record Accepted(UUID notificationId, Status status, boolean repeated) {
	}

}
