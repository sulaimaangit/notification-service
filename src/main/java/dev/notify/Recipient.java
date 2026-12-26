package dev.notify;

import java.util.List;

/** @param mutedTypes the notification types this user does not want */
public record Recipient(String userId, String email, List<String> mutedTypes) {

}
