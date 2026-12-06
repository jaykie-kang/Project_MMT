package chat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.sql.*;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Lưu trữ bền vững (SQLite): outbox, inbox, bộ đếm sequence, trạng thái peer, nhật ký trạng thái.
 * Mọi hàm đều synchronized (một connection duy nhất, đủ cho quy mô demo).
 */
final class Db {
    static final ObjectMapper M = new ObjectMapper();
    private final Connection c;

    Db(String path) throws SQLException {
        try { Class.forName("org.sqlite.JDBC"); } catch (ClassNotFoundException e) { throw new SQLException("sqlite-jdbc driver not on classpath", e); }
        c = DriverManager.getConnection("jdbc:sqlite:" + path);
        try (Statement s = c.createStatement()) {
            s.execute("PRAGMA journal_mode=WAL");
            s.execute("PRAGMA synchronous=FULL");   // Inbox phải bền trước khi ACK
            s.execute("CREATE TABLE IF NOT EXISTS outbox(message_id TEXT PRIMARY KEY, receiver_id TEXT NOT NULL,"
                    + " seq INTEGER NOT NULL, content TEXT NOT NULL, ts INTEGER NOT NULL,"
                    + " status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, last_attempt INTEGER NOT NULL DEFAULT 0)");
            s.execute("CREATE INDEX IF NOT EXISTS ix_outbox_peer ON outbox(receiver_id, status, seq)");
            s.execute("CREATE TABLE IF NOT EXISTS inbox(message_id TEXT PRIMARY KEY, sender_id TEXT NOT NULL,"
                    + " seq INTEGER NOT NULL, content TEXT NOT NULL, ts INTEGER NOT NULL,"
                    + " received_at INTEGER NOT NULL, read INTEGER NOT NULL DEFAULT 0)");
            s.execute("CREATE INDEX IF NOT EXISTS ix_inbox_peer ON inbox(sender_id, seq)");
            s.execute("CREATE TABLE IF NOT EXISTS counters(peer_id TEXT PRIMARY KEY, next_seq INTEGER NOT NULL)");
            s.execute("CREATE TABLE IF NOT EXISTS peers(peer_id TEXT PRIMARY KEY, state TEXT NOT NULL, updated_at INTEGER NOT NULL)");
            s.execute("CREATE TABLE IF NOT EXISTS message_status(id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    + " message_id TEXT NOT NULL, status TEXT NOT NULL, at INTEGER NOT NULL)");
        }
    }

    synchronized long nextSeq(String peer) throws SQLException {
        long seq = 1;
        try (PreparedStatement q = c.prepareStatement("SELECT next_seq FROM counters WHERE peer_id=?")) {
            q.setString(1, peer);
            try (ResultSet r = q.executeQuery()) { if (r.next()) seq = r.getLong(1); }
        }
        try (PreparedStatement u = c.prepareStatement(
                "INSERT INTO counters(peer_id,next_seq) VALUES(?,?) ON CONFLICT(peer_id) DO UPDATE SET next_seq=excluded.next_seq")) {
            u.setString(1, peer); u.setLong(2, seq + 1); u.executeUpdate();
        }
        return seq;
    }

    synchronized void insertOutbox(String id, String peer, long seq, String content, long ts) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO outbox(message_id,receiver_id,seq,content,ts,status) VALUES(?,?,?,?,?, 'PENDING')")) {
            p.setString(1, id); p.setString(2, peer); p.setLong(3, seq); p.setString(4, content); p.setLong(5, ts);
            p.executeUpdate();
        }
        logStatus(id, "PENDING");
    }

    /** @return true nếu là tin MỚI, false nếu message_id đã tồn tại (trùng). */
    synchronized boolean insertInbox(String id, String sender, long seq, String content, long ts) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "INSERT OR IGNORE INTO inbox(message_id,sender_id,seq,content,ts,received_at) VALUES(?,?,?,?,?,?)")) {
            p.setString(1, id); p.setString(2, sender); p.setLong(3, seq); p.setString(4, content);
            p.setLong(5, ts); p.setLong(6, System.currentTimeMillis());
            return p.executeUpdate() == 1;
        }
    }

    synchronized boolean markAcked(String id) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "UPDATE outbox SET status='ACKNOWLEDGED' WHERE message_id=? AND status<>'ACKNOWLEDGED'")) {
            p.setString(1, id);
            boolean ch = p.executeUpdate() == 1;
            if (ch) logStatus(id, "ACKNOWLEDGED");
            return ch;
        }
    }

    /** Đánh dấu ACKNOWLEDGED mọi tin có seq <= n; trả về danh sách message_id vừa đổi. */
    synchronized List<String> ackThrough(String peer, long n) throws SQLException {
        List<String> ids = new ArrayList<>();
        try (PreparedStatement q = c.prepareStatement(
                "SELECT message_id FROM outbox WHERE receiver_id=? AND seq<=? AND status='PENDING'")) {
            q.setString(1, peer); q.setLong(2, n);
            try (ResultSet r = q.executeQuery()) { while (r.next()) ids.add(r.getString(1)); }
        }
        for (String id : ids) markAcked(id);
        return ids;
    }

    /** Số seq liên tục lớn nhất đã lưu trong Inbox từ peer (1..n không thiếu). */
    synchronized long contiguousSeq(String peer) throws SQLException {
        long expect = 1;
        try (PreparedStatement q = c.prepareStatement("SELECT seq FROM inbox WHERE sender_id=? ORDER BY seq")) {
            q.setString(1, peer);
            try (ResultSet r = q.executeQuery()) {
                while (r.next()) { long s = r.getLong(1); if (s == expect) expect++; else if (s > expect) break; }
            }
        }
        return expect - 1;
    }

    synchronized void touchAttempt(String id) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "UPDATE outbox SET attempts=attempts+1, last_attempt=? WHERE message_id=?")) {
            p.setLong(1, System.currentTimeMillis()); p.setString(2, id); p.executeUpdate();
        }
    }

    /** Các tin PENDING của peer theo thứ tự seq; onlyDue=true chỉ lấy tin đến hạn retry (exponential backoff). */
    synchronized List<ObjectNode> pending(String peer, boolean onlyDue) throws SQLException {
        List<ObjectNode> out = new ArrayList<>();
        try (PreparedStatement q = c.prepareStatement(
                "SELECT message_id,seq,content,ts,attempts,last_attempt FROM outbox WHERE receiver_id=? AND status='PENDING' ORDER BY seq")) {
            q.setString(1, peer);
            try (ResultSet r = q.executeQuery()) {
                long now = System.currentTimeMillis();
                while (r.next()) {
                    int attempts = r.getInt(5);
                    long due = r.getLong(6) + Math.min(30_000L, 2_000L << Math.min(attempts, 4));
                    if (onlyDue && now < due) continue;
                    ObjectNode n = M.createObjectNode();
                    n.put("message_id", r.getString(1)); n.put("seq", r.getLong(2));
                    n.put("content", r.getString(3)); n.put("ts", r.getLong(4));
                    out.add(n);
                }
            }
        }
        return out;
    }

    synchronized List<String> peersWithPending() throws SQLException {
        List<String> l = new ArrayList<>();
        try (Statement s = c.createStatement();
             ResultSet r = s.executeQuery("SELECT DISTINCT receiver_id FROM outbox WHERE status='PENDING'")) {
            while (r.next()) l.add(r.getString(1));
        }
        return l;
    }

    synchronized ArrayNode history(String peer, int limit) throws SQLException {
        ArrayNode arr = M.createArrayNode();
        String sql = "SELECT * FROM (SELECT 'out' d,message_id,content,ts,status,seq,1 rd FROM outbox WHERE receiver_id=?"
                + " UNION ALL SELECT 'in',message_id,content,ts,'RECEIVED',seq,read FROM inbox WHERE sender_id=?)"
                + " ORDER BY ts DESC LIMIT ?";
        List<ObjectNode> rows = new ArrayList<>();
        try (PreparedStatement q = c.prepareStatement(sql)) {
            q.setString(1, peer); q.setString(2, peer); q.setInt(3, limit);
            try (ResultSet r = q.executeQuery()) {
                while (r.next()) {
                    ObjectNode n = M.createObjectNode();
                    n.put("direction", r.getString(1)); n.put("message_id", r.getString(2));
                    n.put("content", r.getString(3)); n.put("ts", r.getLong(4));
                    n.put("status", r.getString(5)); n.put("seq", r.getLong(6)); n.put("read", r.getInt(7) == 1);
                    rows.add(n);
                }
            }
        }
        for (int i = rows.size() - 1; i >= 0; i--) arr.add(rows.get(i));
        return arr;
    }

    synchronized void markRead(String peer) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("UPDATE inbox SET read=1 WHERE sender_id=? AND read=0")) {
            p.setString(1, peer); p.executeUpdate();
        }
    }

    synchronized Map<String, Integer> unread() throws SQLException {
        Map<String, Integer> m = new LinkedHashMap<>();
        try (Statement s = c.createStatement();
             ResultSet r = s.executeQuery("SELECT sender_id,COUNT(*) FROM inbox WHERE read=0 GROUP BY sender_id")) {
            while (r.next()) m.put(r.getString(1), r.getInt(2));
        }
        return m;
    }

    synchronized ObjectNode counts() throws SQLException {
        ObjectNode n = M.createObjectNode();
        try (Statement s = c.createStatement()) {
            try (ResultSet r = s.executeQuery("SELECT COUNT(*) FROM inbox")) { r.next(); n.put("inbox", r.getLong(1)); }
            try (ResultSet r = s.executeQuery("SELECT COUNT(*) FROM outbox")) { r.next(); n.put("outbox", r.getLong(1)); }
            try (ResultSet r = s.executeQuery("SELECT COUNT(*) FROM outbox WHERE status='ACKNOWLEDGED'")) { r.next(); n.put("acknowledged", r.getLong(1)); }
            try (ResultSet r = s.executeQuery("SELECT COUNT(*) FROM outbox WHERE status='PENDING'")) { r.next(); n.put("pending", r.getLong(1)); }
        }
        return n;
    }

    synchronized void setPeerState(String peer, String state) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "INSERT INTO peers(peer_id,state,updated_at) VALUES(?,?,?) ON CONFLICT(peer_id) DO UPDATE SET state=excluded.state, updated_at=excluded.updated_at")) {
            p.setString(1, peer); p.setString(2, state); p.setLong(3, System.currentTimeMillis()); p.executeUpdate();
        }
    }

    private void logStatus(String id, String status) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("INSERT INTO message_status(message_id,status,at) VALUES(?,?,?)")) {
            p.setString(1, id); p.setString(2, status); p.setLong(3, System.currentTimeMillis()); p.executeUpdate();
        }
    }
}
