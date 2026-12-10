package chat;

import java.io.File;

/** Java Messaging Service: Message Manager + ACK/NACK + Inbox/Outbox + Dedup + Recovery (SQLite). */
public final class Main {
    public static void main(String[] args) throws Exception {
        String name = null, dbPath = null;
        int ctrlPort = 7001, apiPort = 7002, dropAck = 0, crashBeforeStore = 0;
        for (int i = 0; i + 1 < args.length; i += 2) {
            switch (args[i]) {
                case "--name" -> name = args[i + 1];
                case "--ctrl-port" -> ctrlPort = Integer.parseInt(args[i + 1]);
                case "--api-port" -> apiPort = Integer.parseInt(args[i + 1]);
                case "--db" -> dbPath = args[i + 1];
                case "--drop-ack" -> dropAck = Integer.parseInt(args[i + 1]);   // test: % ACK bị bỏ
                case "--crash-before-store" -> crashBeforeStore = Integer.parseInt(args[i + 1]);   // test T09
                default -> { System.err.println("unknown option " + args[i]); System.exit(2); }
            }
        }
        if (name == null) {
            System.err.println("usage: java -jar java-messaging.jar --name <peer_id> [--ctrl-port N] [--api-port N] [--db file] [--drop-ack PCT] [--crash-before-store N]");
            System.exit(2);
        }
        if (dbPath == null) dbPath = "data/" + name + "/messages.db";
        File parent = new File(dbPath).getAbsoluteFile().getParentFile();
        if (parent != null) parent.mkdirs();

        Db db = new Db(dbPath);
        final MessageManager[] holder = new MessageManager[1];
        TransportClient tc = new TransportClient(ctrlPort, ev -> holder[0].onTransportEvent(ev));
        MessageManager mm = new MessageManager(name, db, tc, dropAck, crashBeforeStore);
        holder[0] = mm;
        new ApiServer(apiPort, mm).start();
        mm.start();
        tc.start();
        Thread.currentThread().join();
    }
}
