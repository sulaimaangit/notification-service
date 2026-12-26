package dev.notify.api;

import java.util.List;

import dev.notify.Recipient;
import dev.notify.RecipientRepository;
import dev.notify.Templates;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Where a user gets notifications, and which types they do not want. */
@RestController
@RequestMapping("/api/users/{userId}")
class UserController {

	private final RecipientRepository recipients;

	private final Templates templates;

	UserController(RecipientRepository recipients, Templates templates) {
		this.recipients = recipients;
		this.templates = templates;
	}

	@PutMapping
	Recipient save(@PathVariable @Size(max = 80) String userId, @Valid @RequestBody Preferences request) {
		if (!templates.types().containsAll(request.mutedTypes())) {
			// Otherwise a typing mistake would look saved and the emails would keep coming.
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
					"mutedTypes may only contain " + templates.types());
		}
		var recipient = new Recipient(userId, request.email(), request.mutedTypes());
		recipients.save(recipient);
		return recipient;
	}

	@GetMapping
	ResponseEntity<Recipient> find(@PathVariable String userId) {
		return ResponseEntity.of(recipients.find(userId));
	}

	record Preferences(@NotBlank @Email @Size(max = 254) String email, @NotNull List<@NotNull String> mutedTypes) {
	}

}
