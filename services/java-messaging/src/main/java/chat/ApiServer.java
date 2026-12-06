package chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CopyOnWriteArrayList;

/** API nội bộ cho Gateway (127.0.0.1, JSON mỗi dòng): request {"id","cmd",...} -> response {"id","ok",...}; event {"event",...}. */
final class ApiServer {
    private final int port;
    private final MessageManager mm;
    private final CopyOnWriteArrayList<PrintWriter> subscribers = new CopyOnWriteArrayList<>();

    ApiServer(int port, MessageManager mm) {
        this.port = port; this.mm = mm;
        mm.addListener(this::broadcast);
    }

    private void broadcast(ObjectNode ev) {
        String line = ev.toString();
        for (PrintWriter w : subscribers) {
            synchronized (w) { w.println(line); w.flush(); }
        }
    }

    void start() throws IOException {
        ServerSocket ss = new ServerSocket(port, 16, InetAddress.getByName("127.0.0.1"));
        Thread t = new Thread(() -> {
            while (true) {
                try {
                    Socket s = ss.accept();
                    Thread h = new Thread(() -> serve(s), "api-client");
                    h.setDaemon(true);
                    h.start();
                } catch (IOException e) { return; }
            }
        }, "api-acceptor");
        t.setDaemon(true);
        t.start();
        System.err.println("[java] API listening on 127.0.0.1:" + port);
    }

    private void serve(Socket s) {
        PrintWriter w = null;
        try (s) {
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
            w = new PrintWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), true);
            subscribers.add(w);
            String line;
            while ((line = in.readLine()) != null) {
                ObjectNode resp;
                JsonNode id = null;
                try {
                    JsonNode req = Db.M.readTree(line);
                    id = req.get("id");
                    resp = mm.handleApi(req);
                } catch (Exception e) {
                    resp = Db.M.createObjectNode();
                    resp.put("ok", false); resp.put("error", "INTERNAL_ERROR"); resp.put("message", String.valueOf(e.getMessage()));
                }
                if (id != null) resp.set("id", id);
                synchronized (w) { w.println(resp.toString()); w.flush(); }
            }
        } catch (IOException ignored) {
        } finally {
            if (w != null) subscribers.remove(w);
        }
    }
}
