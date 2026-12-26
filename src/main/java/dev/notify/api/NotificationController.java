package dev.notify.api;

import java.util.List;
import java.util.UUID;

import dev.notify.Notification;
import dev.notify.Notification.Status;
import dev.notify.NotificationRepository;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/notifications")
class NotificationController {

	private final NotificationRepository notifications;

	NotificationController(NotificationRepository notifications) {
		this.notifications = notifications;
	}

	@GetMapping("/{id}")
	ResponseEntity<Notification> find(@PathVariable UUID id) {
		return ResponseEntity.of(notifications.find(id));
	}

	@GetMapping(params = "eventId")
	ResponseEntity<Notification> findByEvent(@RequestParam String eventId) {
		return ResponseEntity.of(notifications.findByEvent(eventId));
	}

	/** The oldest 100 with this status. */
	@GetMapping(params = "status")
	List<Notification> findByStatus(@RequestParam Status status) {
		return notifications.findByStatus(status, 100);
	}

	@PostMapping("/{id}/replay")
	@ResponseStatus(HttpStatus.ACCEPTED)
	Replayed replay(@PathVariable UUID id) {
		int replayed = notifications.replay(id);
		if (replayed == 0) {
			throw new ResponseStatusException(HttpStatus.CONFLICT, "Only failed notifications can be replayed");
		}
		return new Replayed(replayed);
	}

	@PostMapping("/replay")
	@ResponseStatus(HttpStatus.ACCEPTED)
	Replayed replayAll() {
		return new Replayed(notifications.replay(null));
	}

	record Replayed(int replayed) {
	}

}
