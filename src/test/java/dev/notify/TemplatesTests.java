package dev.notify;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.Map;

import dev.notify.Templates.InvalidDataException;

import org.junit.jupiter.api.Test;

class TemplatesTests {

	private final Templates templates = new Templates();

	TemplatesTests() throws IOException {
	}

	@Test
	void htmlFromTheDataIsShownAsTextInTheBody() {
		var mail = templates.render("password-changed", Map.of("name", "<script>alert(1)</script>"));
		assertThat(mail.html()).contains("&lt;script&gt;").doesNotContain("<script>");
	}

	@Test
	void subjectIsPlainTextOnOneLine() {
		var mail = templates.render("order-shipped",
				Map.of("orderId", "A&B\r\nBcc: victim@example.com", "name", "Asha", "carrier", "DTDC"));
		assertThat(mail.subject()).isEqualTo("Your order A&B Bcc: victim@example.com is on its way");
	}

	@Test
	void missingValueAndUnknownTypeAreRefused() {
		assertThatThrownBy(() -> templates.render("order-shipped", Map.of("orderId", "1", "name", "Asha")))
			.isInstanceOf(InvalidDataException.class)
			.hasMessageContaining("carrier");
		assertThatThrownBy(() -> templates.render("nope", Map.of())).isInstanceOf(InvalidDataException.class);
	}

}
