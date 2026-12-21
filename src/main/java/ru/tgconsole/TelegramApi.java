package ru.tgconsole;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Минимальный клиент Telegram Bot API (без сторонних библиотек, кроме Gson из Paper). */
final class TelegramApi {

    record Update(long updateId, long chatId, long userId, long messageId, String text) {
    }

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final String base;

    TelegramApi(String token) {
        this.base = "https://api.telegram.org/bot" + token + "/";
    }

    private JsonObject call(String method, Map<String, String> params, int timeoutSeconds)
            throws IOException, InterruptedException {
        StringBuilder body = new StringBuilder();
        for (Map.Entry<String, String> e : params.entrySet()) {
            if (body.length() > 0) {
                body.append('&');
            }
            body.append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
        }
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + method))
                .timeout(Duration.ofSeconds(timeoutSeconds))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        return JsonParser.parseString(response.body()).getAsJsonObject();
    }

    /** Получить новые сообщения (long polling). offset = -1 вернёт только последнее обновление. */
    List<Update> getUpdates(long offset, int pollSeconds) throws IOException, InterruptedException {
        Map<String, String> p = new LinkedHashMap<>();
        p.put("offset", Long.toString(offset));
        p.put("timeout", Integer.toString(pollSeconds));
        p.put("allowed_updates", "[\"message\"]");
        JsonObject res = call("getUpdates", p, pollSeconds + 15);
        if (!res.has("ok") || !res.get("ok").getAsBoolean()) {
            throw new IOException("Telegram ответил ошибкой: " + res);
        }
        List<Update> out = new ArrayList<>();
        JsonArray arr = res.getAsJsonArray("result");
        for (JsonElement el : arr) {
            JsonObject u = el.getAsJsonObject();
            long id = u.get("update_id").getAsLong();
            if (!u.has("message")) {
                out.add(new Update(id, 0, 0, 0, null));
                continue;
            }
            JsonObject m = u.getAsJsonObject("message");
            long chat = m.getAsJsonObject("chat").get("id").getAsLong();
            long user = m.has("from") ? m.getAsJsonObject("from").get("id").getAsLong() : 0L;
            long messageId = m.has("message_id") ? m.get("message_id").getAsLong() : 0L;
            String text = m.has("text") ? m.get("text").getAsString() : null;
            out.add(new Update(id, chat, user, messageId, text));
        }
        return out;
    }

    /** Отправить сообщение. При лимите Telegram (429) один раз подождёт и повторит. */
    boolean sendMessage(long chatId, String text, boolean html) {
        return sendMessage(chatId, text, html, 0L);
    }

    /** То же, но ответом (reply) на сообщение replyTo; replyTo = 0 значит обычное сообщение. */
    boolean sendMessage(long chatId, String text, boolean html, long replyTo) {
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                Map<String, String> p = new LinkedHashMap<>();
                p.put("chat_id", Long.toString(chatId));
                p.put("text", text);
                p.put("disable_web_page_preview", "true");
                if (html) {
                    p.put("parse_mode", "HTML");
                }
                if (replyTo != 0L) {
                    p.put("reply_parameters", "{\"message_id\":" + replyTo + ",\"allow_sending_without_reply\":true}");
                }
                JsonObject res = call("sendMessage", p, 20);
                if (res.has("ok") && res.get("ok").getAsBoolean()) {
                    return true;
                }
                if (res.has("error_code") && res.get("error_code").getAsInt() == 429 && res.has("parameters")) {
                    int wait = res.getAsJsonObject("parameters").get("retry_after").getAsInt();
                    Thread.sleep(Math.min(wait, 30) * 1000L);
                    continue;
                }
                return false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception ignored) {
            // сеть недоступна: сообщение пропускается
        }
        return false;
    }
}
