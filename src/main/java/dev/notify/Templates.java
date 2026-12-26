package dev.notify;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import com.samskivert.mustache.Mustache;
import com.samskivert.mustache.MustacheException;
import com.samskivert.mustache.Template;

import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Component;

/**
 * One file per notification type in resources/notifications. The first line is the subject and
 * the rest is the HTML body. Adding a type is adding a file.
 */
@Component
public class Templates {

	private final Map<String, MailTemplate> templates = new TreeMap<>();

	Templates() throws IOException {
		for (Resource file : new PathMatchingResourcePatternResolver()
			.getResources("classpath:notifications/*.mustache")) {
			String[] parts = file.getContentAsString(StandardCharsets.UTF_8).split("\\R", 2);
			// Only the body is HTML. Escaping the subject would show &amp; in the inbox.
			templates.put(file.getFilename().replace(".mustache", ""),
					new MailTemplate(Mustache.compiler().escapeHTML(false).compile(parts[0]),
							Mustache.compiler().escapeHTML(true).compile(parts[1])));
		}
	}

	public Set<String> types() {
		return templates.keySet();
	}

	/** @throws InvalidDataException if a value the template needs is missing */
	public Mail render(String type, Map<String, String> data) {
		MailTemplate template = templates.get(type);
		if (template == null) {
			throw new InvalidDataException("There is no notification type '" + type + "'. Known types: " + types());
		}
		try {
			// A line break in a subject could add headers of the sender's choice.
			return new Mail(template.subject().execute(data).replaceAll("\\R", " "), template.body().execute(data));
		}
		catch (MustacheException.Context ex) {
			throw new InvalidDataException("The data has no value for '" + ex.key + "'");
		}
	}

	private record MailTemplate(Template subject, Template body) {
	}

	public record Mail(String subject, String html) {
	}

	public static class InvalidDataException extends RuntimeException {

		InvalidDataException(String message) {
			super(message);
		}

	}

}
