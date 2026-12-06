package chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/** Kết nối tới control API của C++ Transport (JSON mỗi dòng); tự reconnect. */
final class TransportClient {
    private final int port;
    private final Consumer<JsonNode> onEvent;
    private volatile Writer out;

    TransportClient(int port, Consumer<JsonNode> onEvent) {
        this.port = port;
        this.onEvent = onEvent;
    }

    void start() {
        Thread t = new Thread(this::loop, "transport-client");
        t.setDaemon(true);
        t.start();
    }

    private void loop() {
        while (true) {
            try (Socket s = new Socket("127.0.0.1", port)) {
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
                synchronized (this) { out = new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8); }
                System.err.println("[java] connected to transport :" + port);
                String line;
                while ((line = in.readLine()) != null) {
                    try { onEvent.accept(Db.M.readTree(line)); }
                    catch (Exception e) { System.err.println("[java] bad event: " + e); }
                }
            } catch (IOException e) {
                // transport chưa sẵn sàng / bị ngắt: thử lại
            }
            synchronized (this) { out = null; }
            try { Thread.sleep(1000); } catch (InterruptedException ie) { return; }
        }
    }

    /** @return false nếu chưa kết nối được tới transport. */
    synchronized boolean send(ObjectNode cmd) {
        if (out == null) return false;
        try {
            out.write(cmd.toString());
            out.write('\n');
            out.flush();
            return true;
        } catch (IOException e) {
            out = null;
            return false;
        }
    }
}
