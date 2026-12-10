package chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Vòng đời tin nhắn (PDF §5.2/5.4/5.5):
 *  - Sender: lưu Outbox PENDING TRƯỚC khi gửi; ACKNOWLEDGED khi nhận ACK (at-least-once).
 *  - Receiver: lưu Inbox (bền) TRƯỚC khi ACK; trùng message_id -> không lưu/hiển thị lại nhưng vẫn ACK.
 *  - Recovery: khi peer kết nối lại, trao đổi SYNC_REQUEST/SYNC_RESPONSE rồi gửi lại tin chưa được xác nhận.
 */
final class MessageManager {
    private final String me;
    private final Db db;
    private final TransportClient transport;
    private final int dropAckPercent;                       // chỉ dùng để test T07 (mô phỏng mất ACK)
    private final int crashBeforeStore;                     // chỉ dùng để test T09: crash khi nhận tin mới thứ N, TRƯỚC khi lưu Inbox
    private final Set<String> incomingSeen = ConcurrentHashMap.newKeySet();
    private final Set<String> connected = ConcurrentHashMap.newKeySet();
    private final CopyOnWriteArrayList<Consumer<ObjectNode>> listeners = new CopyOnWriteArrayList<>();
    final AtomicLong received = new AtomicLong(), duplicates = new AtomicLong(), acksDropped = new AtomicLong();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "retry-timer"); t.setDaemon(true); return t;
    });

    MessageManager(String me, Db db, TransportClient transport, int dropAckPercent, int crashBeforeStore) {
        this.me = me; this.db = db; this.transport = transport; this.dropAckPercent = dropAckPercent;
        this.crashBeforeStore = crashBeforeStore;
    }

    void addListener(Consumer<ObjectNode> l) { listeners.add(l); }

    void start() {
        timer.scheduleWithFixedDelay(this::retryDue, 2, 2, TimeUnit.SECONDS);
    }

    private void push(ObjectNode ev) { for (Consumer<ObjectNode> l : listeners) l.accept(ev); }

    // ── API từ Gateway ──────────────────────────────────────────────────────
    synchronized ObjectNode sendMessage(String receiver, String content) throws Exception {
        String id = UUID.randomUUID().toString();
        long ts = System.currentTimeMillis();
        long seq = db.nextSeq(receiver);
        db.insertOutbox(id, receiver, seq, content, ts);     // 1) lưu bền
        ObjectNode r = Db.M.createObjectNode();
        r.put("message_id", id); r.put("seq", seq); r.put("ts", ts); r.put("status", "PENDING");
        r.put("peer_id", receiver); r.put("content", content);
        transmit(receiver, id, seq, content, ts);             // 2) rồi mới gửi
        return r;
    }

    private void transmit(String peer, String id, long seq, String content, long ts) {
        try { db.touchAttempt(id); } catch (Exception e) { System.err.println("[java] touch: " + e); }
        ObjectNode pkt = Db.M.createObjectNode();
        pkt.put("type", "MESSAGE"); pkt.put("message_id", id); pkt.put("sequence_number", seq);
        pkt.put("timestamp", ts); pkt.put("content", content);
        ObjectNode cmd = Db.M.createObjectNode();
        cmd.put("cmd", "SEND"); cmd.put("peer_id", peer); cmd.set("packet", pkt);
        transport.send(cmd);
    }

    private void sendControl(String peer, ObjectNode pkt) {
        ObjectNode cmd = Db.M.createObjectNode();
        cmd.put("cmd", "SEND"); cmd.put("peer_id", peer); cmd.set("packet", pkt);
        transport.send(cmd);
    }

    // ── Sự kiện từ C++ Transport ────────────────────────────────────────────
    void onTransportEvent(JsonNode ev) {
        try {
            String type = ev.path("event").asText("");
            switch (type) {
                case "STATE" -> {
                    connected.clear();
                    for (JsonNode n : ev.path("connected")) { connected.add(n.asText()); onPeerUp(n.asText()); }
                }
                case "PEER_UP" -> { String p = ev.path("peer_id").asText(); connected.add(p); db.setPeerState(p, "CONNECTED"); onPeerUp(p); }
                case "PEER_DOWN" -> { String p = ev.path("peer_id").asText(); connected.remove(p); db.setPeerState(p, "DISCONNECTED"); }
                case "PACKET_IN" -> onPacket(ev.path("peer_id").asText(), ev.path("packet"));
                default -> { }
            }
        } catch (Exception e) {
            System.err.println("[java] event error: " + e);
        }
    }

    private void onPacket(String from, JsonNode p) throws Exception {
        switch (p.path("type").asText("")) {
            case "MESSAGE" -> onMessage(from, p);
            case "ACK" -> {
                String id = p.path("message_id").asText("");
                if (!id.isEmpty() && db.markAcked(id)) pushStatus(id, from, "ACKNOWLEDGED");
            }
            case "NACK" -> System.err.println("[java] NACK from " + from + ": " + p.path("error_code").asText());
            case "SYNC_REQUEST" -> { applySync(from, p.path("acked_through").asLong(0)); sendSync(from, "SYNC_RESPONSE"); }
            case "SYNC_RESPONSE" -> applySync(from, p.path("acked_through").asLong(0));
            default -> { }
        }
    }

    private void onMessage(String from, JsonNode p) throws Exception {
        String id = p.path("message_id").asText("");
        JsonNode content = p.path("content");
        if (id.isEmpty() || !content.isTextual() || !p.path("sequence_number").canConvertToLong()) {
            ObjectNode nack = Db.M.createObjectNode();
            nack.put("type", "NACK"); nack.put("message_id", id); nack.put("error_code", "BAD_REQUEST");
            sendControl(from, nack);
            return;
        }
        long seq = p.path("sequence_number").asLong();
        long ts = p.path("timestamp").asLong(System.currentTimeMillis());
        if (crashBeforeStore > 0 && incomingSeen.add(id) && incomingSeen.size() == crashBeforeStore) {   // đếm message_id khác nhau
            System.err.println("[java] TEST crash-before-store: halt trước khi lưu " + id);
            Runtime.getRuntime().halt(137);                   // mô phỏng crash: không lưu, không ACK
        }
        boolean isNew = db.insertInbox(id, from, seq, content.asText(), ts);   // bền trước khi ACK
        if (isNew) received.incrementAndGet(); else duplicates.incrementAndGet();

        if (dropAckPercent > 0 && ThreadLocalRandom.current().nextInt(100) < dropAckPercent) {
            acksDropped.incrementAndGet();                    // mô phỏng ACK bị mất
        } else {
            ObjectNode ack = Db.M.createObjectNode();
            ack.put("type", "ACK"); ack.put("message_id", id); ack.put("ack_status", isNew ? "STORED" : "DUPLICATE");
            sendControl(from, ack);                           // trùng vẫn ACK để sender dừng retry
        }
        if (isNew) {
            ObjectNode ev = Db.M.createObjectNode();
            ev.put("event", "MESSAGE_RECEIVED"); ev.put("peer_id", from); ev.put("message_id", id);
            ev.put("seq", seq); ev.put("ts", ts); ev.put("content", content.asText());
            push(ev);
        }
    }

    // ── Recovery ────────────────────────────────────────────────────────────
    private void onPeerUp(String peer) throws Exception {
        sendSync(peer, "SYNC_REQUEST");
        resendPending(peer, false);
    }

    private void sendSync(String peer, String type) throws Exception {
        ObjectNode pkt = Db.M.createObjectNode();
        pkt.put("type", type); pkt.put("acked_through", db.contiguousSeq(peer));
        sendControl(peer, pkt);
    }

    private void applySync(String peer, long ackedThrough) throws Exception {
        for (String id : db.ackThrough(peer, ackedThrough)) pushStatus(id, peer, "ACKNOWLEDGED");
        resendPending(peer, false);
    }

    private void resendPending(String peer, boolean onlyDue) throws Exception {
        for (ObjectNode m : db.pending(peer, onlyDue))
            transmit(peer, m.get("message_id").asText(), m.get("seq").asLong(), m.get("content").asText(), m.get("ts").asLong());
    }

    /** Retry định kỳ cho tin chưa ACK (ACK bị mất) với backoff 2s,4s,8s,... tối đa 30s. */
    private void retryDue() {
        try { for (String peer : connected) resendPending(peer, true); }
        catch (Exception e) { System.err.println("[java] retry: " + e); }
    }

    private void pushStatus(String id, String peer, String status) {
        ObjectNode ev = Db.M.createObjectNode();
        ev.put("event", "MESSAGE_STATUS"); ev.put("message_id", id); ev.put("peer_id", peer); ev.put("status", status);
        push(ev);
    }

    // ── Truy vấn cho Gateway ────────────────────────────────────────────────
    ObjectNode handleApi(JsonNode req) throws Exception {
        ObjectNode r = Db.M.createObjectNode();
        switch (req.path("cmd").asText("")) {
            case "SEND_MESSAGE" -> {
                String to = req.path("receiver_id").asText(""), text = req.path("content").asText("");
                if (to.isEmpty() || text.isEmpty()) { r.put("ok", false); r.put("error", "BAD_REQUEST"); }
                else { r.setAll(sendMessage(to, text)); r.put("ok", true); }
            }
            case "GET_HISTORY" -> { r.set("messages", db.history(req.path("peer_id").asText(), req.path("limit").asInt(200))); r.put("ok", true); }
            case "MARK_READ" -> { db.markRead(req.path("peer_id").asText()); r.put("ok", true); }
            case "GET_UNREAD" -> { r.set("unread", Db.M.valueToTree(db.unread())); r.put("ok", true); }
            case "PENDING_PEERS" -> { r.set("peers", Db.M.valueToTree(db.peersWithPending())); r.put("ok", true); }
            case "STATS" -> {
                r.setAll(db.counts());
                r.put("received_total", received.get()); r.put("duplicates_detected", duplicates.get()); r.put("acks_dropped", acksDropped.get());
                r.put("ok", true);
            }
            default -> { r.put("ok", false); r.put("error", "BAD_REQUEST"); }
        }
        return r;
    }

    Map<String, Boolean> connectedView() { Map<String, Boolean> m = new ConcurrentHashMap<>(); for (String p : connected) m.put(p, true); return m; }
}
