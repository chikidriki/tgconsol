package ru.tgconsole;

import org.bukkit.Bukkit;
import org.bukkit.plugin.java.JavaPlugin;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Консоль сервера в Telegram-боте: сообщения боту выполняются как консольные команды,
 * а новые строки из logs/latest.log приходят обратно в чат.
 */
public final class TgConsole extends JavaPlugin {

    private static final int MAX_MESSAGE = 3800;

    private TelegramApi api;
    private volatile boolean running;
    private Thread poller;
    private ScheduledExecutorService scheduler;

    private final Set<Long> admins = new HashSet<>();
    private final Set<Long> subscribers = ConcurrentHashMap.newKeySet();
    private final Set<String> blocked = new HashSet<>();
    private final List<Pattern> ignore = new ArrayList<>();
    private final ConcurrentLinkedQueue<String> pending = new ConcurrentLinkedQueue<>();

    private File logFile;
    private long logPos;
    private final ByteArrayOutputStream partial = new ByteArrayOutputStream();

    @Override
    public void onEnable() {
        saveDefaultConfig();
        String token = getConfig().getString("bot-token", "").trim();
        if (token.isEmpty() || token.equals("PUT_TOKEN_HERE")) {
            getLogger().severe("Укажите bot-token в plugins/TgConsole/config.yml и перезапустите сервер.");
            getServer().getPluginManager().disablePlugin(this);
            return;
        }
        api = new TelegramApi(token);

        admins.addAll(getConfig().getLongList("admins"));
        if (getConfig().getBoolean("logs-default", true)) {
            subscribers.addAll(admins);
        }
        for (String c : getConfig().getStringList("blocked-commands")) {
            blocked.add(c.toLowerCase(Locale.ROOT).replaceFirst("^/", ""));
        }
        for (String p : getConfig().getStringList("ignore-patterns")) {
            try {
                ignore.add(Pattern.compile(p));
            } catch (Exception e) {
                getLogger().warning("Неверное регулярное выражение в ignore-patterns: " + p);
            }
        }

        logFile = new File(Bukkit.getWorldContainer(), "logs/latest.log");
        logPos = logFile.exists() ? logFile.length() : 0L;

        running = true;
        int interval = Math.max(1, getConfig().getInt("log-interval-seconds", 2));
        scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "TgConsole-worker");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(this::tailLogs, 1, 1, TimeUnit.SECONDS);
        scheduler.scheduleWithFixedDelay(this::flushLogs, interval, interval, TimeUnit.SECONDS);

        poller = new Thread(this::pollLoop, "TgConsole-poller");
        poller.setDaemon(true);
        poller.start();

        scheduler.execute(() -> notifySubscribers("✅ Консоль подключена. Сервер запущен."));
        if (admins.isEmpty()) {
            getLogger().warning("Список admins пуст: напишите боту /id и добавьте свой ID в config.yml.");
        }
    }

    @Override
    public void onDisable() {
        running = false;
        if (api != null) {
            notifySubscribers("⏹ Сервер останавливается.");
        }
        if (poller != null) {
            poller.interrupt();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    // ---------------------------------------------------------------- Telegram

    private void pollLoop() {
        long offset = 0;
        try {
            // пропускаем всё, что накопилось, пока сервер был выключен (иначе старые команды выполнятся заново)
            List<TelegramApi.Update> last = api.getUpdates(-1, 0);
            if (!last.isEmpty()) {
                offset = last.get(last.size() - 1).updateId() + 1;
            }
        } catch (InterruptedException e) {
            return;
        } catch (Exception e) {
            getLogger().warning("Не удалось связаться с Telegram: " + e.getMessage());
        }
        while (running) {
            try {
                for (TelegramApi.Update u : api.getUpdates(offset, 25)) {
                    offset = Math.max(offset, u.updateId() + 1);
                    if (u.text() != null) {
                        handle(u);
                    }
                }
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                getLogger().warning("Telegram: " + e.getMessage());
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }

    private void handle(TelegramApi.Update u) {
        String text = u.text().trim();
        if (text.isEmpty()) {
            return;
        }
        if (!admins.contains(u.userId())) {
            api.sendMessage(u.chatId(), "⛔ Нет доступа.\nВаш Telegram ID: <code>" + u.userId()
                    + "</code>\nДобавьте его в список admins в config.yml.", true);
            return;
        }
        String first = text.split("\\s+", 2)[0].toLowerCase(Locale.ROOT);
        if (first.startsWith("/")) {
            String cmd = first.substring(1);
            int at = cmd.indexOf('@');
            if (at >= 0) {
                cmd = cmd.substring(0, at);
            }
            String args = text.contains(" ") ? text.substring(text.indexOf(' ') + 1).trim() : "";
            switch (cmd) {
                case "start", "help" -> {
                    api.sendMessage(u.chatId(), helpText(), true);
                    return;
                }
                case "id" -> {
                    api.sendMessage(u.chatId(), "Ваш Telegram ID: <code>" + u.userId() + "</code>", true);
                    return;
                }
                case "logs" -> {
                    handleLogs(u.chatId(), args);
                    return;
                }
                case "tail" -> {
                    handleTail(u.chatId(), args);
                    return;
                }
                default -> {
                    // остальные команды со слэшем выполняются на сервере
                }
            }
        }
        runConsoleCommand(u.chatId(), text.startsWith("/") ? text.substring(1) : text);
    }

    private String helpText() {
        return "<b>Консоль сервера</b>\n"
                + "Любое сообщение выполняется как команда в консоли (со слэшем или без).\n\n"
                + "/logs on, /logs off — включить или выключить поток логов в этом чате\n"
                + "/tail 30 — последние 30 строк лога\n"
                + "/id — ваш Telegram ID\n"
                + "/help — эта справка\n\n"
                + "Пример: <code>list</code>, <code>say Привет</code>, <code>lp user Ник parent set god</code>";
    }

    private void handleLogs(long chatId, String args) {
        if (args.equalsIgnoreCase("on")) {
            subscribers.add(chatId);
            api.sendMessage(chatId, "📡 Логи включены.", false);
        } else if (args.equalsIgnoreCase("off")) {
            subscribers.remove(chatId);
            api.sendMessage(chatId, "🔇 Логи выключены.", false);
        } else {
            api.sendMessage(chatId, "Логи сейчас " + (subscribers.contains(chatId) ? "включены" : "выключены")
                    + ". Используйте /logs on или /logs off.", false);
        }
    }

    private void handleTail(long chatId, String args) {
        int n = 20;
        try {
            n = Integer.parseInt(args.trim());
        } catch (NumberFormatException ignored) {
            // по умолчанию 20 строк
        }
        n = Math.max(1, Math.min(n, 100));
        List<String> lines = lastLines(n);
        if (lines.isEmpty()) {
            api.sendMessage(chatId, "Лог пуст или файл logs/latest.log не найден.", false);
            return;
        }
        sendLinesChunked(chatId, lines);
    }

    private void runConsoleCommand(long chatId, String command) {
        String firstWord = command.trim().split("\\s+", 2)[0].toLowerCase(Locale.ROOT).replaceFirst("^minecraft:", "");
        if (blocked.contains(firstWord)) {
            api.sendMessage(chatId, "⛔ Эта команда запрещена в настройках плагина.", false);
            return;
        }
        api.sendMessage(chatId, "<pre>&gt; " + escape(command) + "</pre>", true);
        Bukkit.getScheduler().runTask(this, () -> {
            try {
                boolean known = Bukkit.dispatchCommand(Bukkit.getConsoleSender(), command);
                if (!known) {
                    scheduler.execute(() -> api.sendMessage(chatId, "❓ Неизвестная команда.", false));
                } else if (!subscribers.contains(chatId)) {
                    scheduler.execute(() -> api.sendMessage(chatId, "✔ Выполнено (логи выключены: /logs on).", false));
                }
            } catch (Throwable t) {
                scheduler.execute(() -> api.sendMessage(chatId, "⚠ Ошибка: " + t, false));
            }
        });
    }

    private void notifySubscribers(String text) {
        for (long chat : subscribers) {
            api.sendMessage(chat, text, false);
        }
    }

    // ------------------------------------------------------------------- логи

    private void tailLogs() {
        try {
            if (!logFile.exists()) {
                return;
            }
            long len = logFile.length();
            if (len < logPos) {
                logPos = 0; // файл заменили при перезапуске
                partial.reset();
            }
            if (len == logPos) {
                return;
            }
            try (RandomAccessFile raf = new RandomAccessFile(logFile, "r")) {
                raf.seek(logPos);
                int toRead = (int) Math.min(len - logPos, 256 * 1024L);
                byte[] buf = new byte[toRead];
                raf.readFully(buf);
                logPos += toRead;
                for (byte b : buf) {
                    if (b == '\n') {
                        acceptLine(new String(partial.toByteArray(), StandardCharsets.UTF_8));
                        partial.reset();
                    } else {
                        partial.write(b);
                    }
                }
            }
        } catch (IOException e) {
            // файл мог быть временно недоступен
        }
    }

    private void acceptLine(String raw) {
        String line = raw.replace("\r", "").replaceAll("\u001B\\[[;\\d]*[A-Za-z]", "");
        if (line.isBlank()) {
            return;
        }
        for (Pattern p : ignore) {
            if (p.matcher(line).find()) {
                return;
            }
        }
        if (line.length() > 1000) {
            line = line.substring(0, 1000) + "…";
        }
        pending.add(line);
    }

    private void flushLogs() {
        if (subscribers.isEmpty()) {
            pending.clear();
            return;
        }
        if (pending.isEmpty()) {
            return;
        }
        if (pending.size() > 3000) {
            int drop = pending.size() - 1000;
            for (int i = 0; i < drop; i++) {
                pending.poll();
            }
            pending.add("… пропущено строк: " + drop);
        }
        StringBuilder sb = new StringBuilder();
        while (!pending.isEmpty()) {
            String esc = escape(pending.peek());
            if (sb.length() > 0 && sb.length() + esc.length() + 1 > MAX_MESSAGE) {
                break;
            }
            pending.poll();
            sb.append(esc).append('\n');
        }
        String message = "<pre>" + sb + "</pre>";
        for (long chat : subscribers) {
            api.sendMessage(chat, message, true);
        }
    }

    private void sendLinesChunked(long chatId, List<String> lines) {
        StringBuilder sb = new StringBuilder();
        for (String line : lines) {
            String esc = escape(line.length() > 1000 ? line.substring(0, 1000) + "…" : line);
            if (sb.length() > 0 && sb.length() + esc.length() + 1 > MAX_MESSAGE) {
                api.sendMessage(chatId, "<pre>" + sb + "</pre>", true);
                sb.setLength(0);
            }
            sb.append(esc).append('\n');
        }
        if (sb.length() > 0) {
            api.sendMessage(chatId, "<pre>" + sb + "</pre>", true);
        }
    }

    private List<String> lastLines(int count) {
        List<String> out = new ArrayList<>();
        if (logFile == null || !logFile.exists()) {
            return out;
        }
        try (RandomAccessFile raf = new RandomAccessFile(logFile, "r")) {
            long len = raf.length();
            long start = Math.max(0, len - 128 * 1024L);
            raf.seek(start);
            byte[] buf = new byte[(int) (len - start)];
            raf.readFully(buf);
            String[] all = new String(buf, StandardCharsets.UTF_8).split("\n");
            int from = Math.max(0, all.length - count);
            for (int i = from; i < all.length; i++) {
                String line = all[i].replace("\r", "").replaceAll("\u001B\\[[;\\d]*[A-Za-z]", "");
                if (!line.isBlank()) {
                    out.add(line);
                }
            }
        } catch (IOException e) {
            // вернём то, что успели прочитать
        }
        return out;
    }

    private static String escape(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
