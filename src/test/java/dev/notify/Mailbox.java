package dev.notify;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.List;

import com.jayway.jsonpath.JsonPath;

/** Reads and controls Mailpit, the test mail server. */
class Mailbox {

	private final HttpClient http = HttpClient.newHttpClient();

	private final String address;

	Mailbox(String host, int port) {
		this.address = "http://" + host + ":" + port + "/api/v1/";
	}

	/** The subjects of all emails to this address, oldest first. */
	List<String> subjects(String recipient) {
		return JsonPath.<List<String>>read(search(recipient), "$.messages[*].Subject").reversed();
	}

	String html(String recipient) {
		String id = JsonPath.read(search(recipient), "$.messages[0].ID");
		return JsonPath.read(send(request("message/" + id).GET()), "$.HTML");
	}

	String messageId(String recipient) {
		return JsonPath.read(search(recipient), "$.messages[0].MessageID");
	}

	void refuseRecipients(int code) {
		chaos("""
				{"Recipient": {"ErrorCode": %d, "Probability": 100}}""".formatted(code));
	}

	void acceptRecipients() {
		chaos("""
				{"Recipient": {"ErrorCode": 451, "Probability": 0}}""");
	}

	private void chaos(String json) {
		send(request("chaos").header("Content-Type", "application/json").PUT(BodyPublishers.ofString(json)));
	}

	private String search(String recipient) {
		String query = URLEncoder.encode("to:\"" + recipient + "\"", StandardCharsets.UTF_8);
		return send(request("search?limit=1000&query=" + query).GET());
	}

	private HttpRequest.Builder request(String path) {
		return HttpRequest.newBuilder(URI.create(address + path));
	}

	private String send(HttpRequest.Builder request) {
		try {
			var response = http.send(request.build(), BodyHandlers.ofString());
			if (response.statusCode() != 200) {
				throw new IllegalStateException("Mailpit answered " + response.statusCode() + ": " + response.body());
			}
			return response.body();
		}
		catch (IOException ex) {
			throw new IllegalStateException(ex);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException(ex);
		}
	}

}
