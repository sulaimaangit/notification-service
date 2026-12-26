package dev.notify.delivery;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import dev.notify.Templates.Mail;
import jakarta.mail.MessagingException;
import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

@Component
class Mailer {

	private final JavaMailSender mail;

	private final String sender;

	Mailer(JavaMailSender mail, @Value("${notify.sender}") String sender) {
		this.mail = mail;
		this.sender = sender;
	}

	/** @throws RefusedException if trying again cannot help */
	void send(UUID notificationId, String address, Mail content) {
		try {
			mail.send(message -> {
				var helper = new MimeMessageHelper(message, StandardCharsets.UTF_8.name());
				helper.setFrom(sender);
				helper.setTo(address);
				helper.setSubject(content.subject());
				helper.setText(content.html(), true);
				// The same for every attempt, so a duplicate can be recognised as one.
				message.setHeader("Message-ID", "<" + notificationId + "@" + sender.split("@")[1] + ">");
			});
		}
		catch (MailSendException ex) {
			for (Exception failure : ex.getMessageExceptions()) {
				if (isFinal(failure)) {
					throw new RefusedException(failure);
				}
			}
			throw ex;
		}
	}

	/** SMTP answers from 500 up mean "never", such as an unknown address. The 400s mean "not now". */
	private static boolean isFinal(Exception failure) {
		int code = switch (failure) {
			case SMTPAddressFailedException address -> address.getReturnCode();
			case SMTPSendFailedException send -> send.getReturnCode();
			case null, default -> 0;
		};
		return code >= 500
				|| failure instanceof MessagingException messaging && messaging.getNextException() != null
						&& isFinal(messaging.getNextException());
	}

	static class RefusedException extends RuntimeException {

		RefusedException(Exception cause) {
			super("The mail server refused the message: " + cause.getMessage(), cause);
		}

	}

}
