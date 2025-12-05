import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;

/**
 * P2P chat node with:
 *  - General gossip chat (GMSG) forwarded to all peers (multi-hop).
 *  - Private direct chat mode: /connect host:port -> all typing goes private until /general.
 *
 * Usage:
 *   javac Node.java
 *   java Node <username> <port> [peerHost:peerPort ...]
 *
 * Commands:
 *   /connect host:port   -> create a direct private peer and switch to private mode
 *   /peers               -> list connected peers
 *   /history             -> show local chat history
 *   /general             -> switch back to general gossip mode
 *   /quit                -> exit
 */
public class node2 {
    private final String username;
    private final int port;
    private final ServerSocket serverSocket;
    private final List<PeerConnection> peers = Collections.synchronizedList(new ArrayList<>());
    private final List<String> history = Collections.synchronizedList(new ArrayList<>());
    private final Path historyFile;
    private final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
    // seen message ids to avoid loops
    private final Set<String> seenMessages = ConcurrentHashMap.newKeySet();

    // When non-null, everything typed goes to this peer (private mode)
    private volatile PeerConnection privatePeer = null;

    public node2(String username, int port) throws IOException {
        this.username = username;
        this.port = port;
        this.serverSocket = new ServerSocket(this.port);
        this.historyFile = Paths.get("history_" + port + ".txt");
        loadHistory();
    }

    private void loadHistory() {
        if (Files.exists(historyFile)) {
            try {
                List<String> lines = Files.readAllLines(historyFile);
                history.addAll(lines);
            } catch (IOException e) {
                System.err.println("Could not read history file: " + e.getMessage());
            }
        }
    }

    private void appendHistory(String line) {
        history.add(line);
        try {
            Files.write(historyFile, Collections.singletonList(line), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Failed to write history: " + e.getMessage());
        }
    }

    public void startAccepting() {
        Thread acceptThread = new Thread(() -> {
            System.out.println("[" + username + "] Listening on port " + port);
            while (!serverSocket.isClosed()) {
                try {
                    Socket s = serverSocket.accept();
                    PeerConnection pc = new PeerConnection(s, false);
                    peers.add(pc);
                    new Thread(pc).start();
                } catch (IOException e) {
                    if (serverSocket.isClosed()) break;
                    System.err.println("Accept error: " + e.getMessage());
                }
            }
        });
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    public void connectTo(String host, int remotePort) {
        // Avoid connecting to self on same port
        if ((host.equals("localhost") || host.equals("127.0.0.1")) && remotePort == this.port) {
            System.out.println("Can't connect to self (same port).");
            return;
        }

        // If we already have a peer with that remote listening port, reuse it and make it private
        synchronized (peers) {
            for (PeerConnection pc : peers) {
                if (pc.remotePort == remotePort && (pc.socket.getInetAddress().getHostAddress().equals(host) || pc.socket.getInetAddress().getHostAddress().equals("127.0.0.1") && host.equals("localhost"))) {
                    privatePeer = pc;
                    System.out.println("Using existing connection to " + pc.remoteUser + " as private peer. (Private mode ON)");
                    return;
                }
            }
        }

        try {
            Socket s = new Socket(host, remotePort);
            PeerConnection pc = new PeerConnection(s, true);
            peers.add(pc);
            new Thread(pc).start();
            // wait briefly for handshake to establish remoteUser/remotePort (best-effort)
            Thread.sleep(100);
            privatePeer = pc;
            System.out.println("Connected and switched to private mode with " + host + ":" + remotePort);
        } catch (IOException e) {
            System.err.println("Failed to connect to " + host + ":" + remotePort + " -> " + e.getMessage());
        } catch (InterruptedException ignored) {}
    }

    // Create and gossip a general message (GMSG)
    public void sendGeneral(String message) {
        String id = UUID.randomUUID().toString();
        String payload = String.format("GMSG:%s:%d:%s:%s", id, port, username, message);
        // mark seen locally
        seenMessages.add(id);

        String timestamp = sdf.format(new Date());
        String record = String.format("[%s] %s: %s", timestamp, username, message);
        appendHistory(record);
        System.out.println(record);
        forwardToPeers(payload, null); // forward to all peers
    }

    // Send private message to current privatePeer (PM)
    public void sendPrivate(String message) {
        PeerConnection pc = privatePeer;
        if (pc == null) {
            System.out.println("No private peer selected. Use /connect host:port first.");
            return;
        }
        String payload = String.format("PM:%s:%s", username, message);
        boolean ok = pc.send(payload);
        if (!ok) {
            System.out.println("Failed to send private message (peer closed).");
            privatePeer = null;
            return;
        }
        String timestamp = sdf.format(new Date());
        String record = String.format("[%s] (private to %s) %s: %s", timestamp, pc.remoteUser!=null?pc.remoteUser:pc.socket.getInetAddress().getHostAddress(), username, message);
        appendHistory(record);
        System.out.println(record);
    }

    // Forward a line (usually a GMSG) to all peers except 'except' (the connection it came from)
    public void forwardToPeers(String line, PeerConnection except) {
        synchronized (peers) {
            Iterator<PeerConnection> it = peers.iterator();
            while (it.hasNext()) {
                PeerConnection pc = it.next();
                if (pc == except) continue;
                if (!pc.send(line)) {
                    it.remove();
                    if (pc == privatePeer) privatePeer = null;
                }
            }
        }
    }

    public void listPeers() {
        synchronized (peers) {
            if (peers.isEmpty()) {
                System.out.println("No connected peers.");
                return;
            }
            System.out.println("Connected peers:");
            for (PeerConnection pc : peers) {
                System.out.println(" - " + pc);
            }
        }
    }

    public void printHistory() {
        synchronized (history) {
            if (history.isEmpty()) {
                System.out.println("[no history]");
                return;
            }
            System.out.println("Local history (file: " + historyFile.toString() + "):");
            for (String line : history) System.out.println(line);
        }
    }

    public void shutdown() {
        System.out.println("Shutting down...");
        try { serverSocket.close(); } catch (IOException ignored) {}
        synchronized (peers) {
            for (PeerConnection pc : peers) pc.close();
            peers.clear();
        }
        System.exit(0);
    }

    private class PeerConnection implements Runnable {
        private final Socket socket;
        private BufferedReader in;
        private BufferedWriter out;
        private String remoteUser = "?";
        private int remotePort = -1;
        private final boolean outgoing;

        PeerConnection(Socket socket, boolean outgoing) {
            this.socket = socket;
            this.outgoing = outgoing;
        }

        @Override
        public String toString() {
            String host = socket.getInetAddress().getHostAddress();
            int sockPort = socket.getPort();
            return String.format("%s@%s:%d (listening:%s)", remoteUser, host, sockPort, remotePort>0?remotePort:"?");
        }

        public boolean send(String raw) {
            try {
                out.write(raw + "\n");
                out.flush();
                return true;
            } catch (IOException e) {
                close();
                return false;
            }
        }

        private void handleIncomingLine(String line, PeerConnection self) {
            if (line == null) return;
            if (line.startsWith("HELLO:")) {
                // HELLO:<username>:<port>
                String[] parts = line.split(":", 3);
                if (parts.length >= 2) remoteUser = parts[1];
                if (parts.length >= 3) {
                    try { remotePort = Integer.parseInt(parts[2]); } catch (NumberFormatException ignored) {}
                }
                // reply with our hello if they didn't initiate
                if (!outgoing) {
                    send("HELLO:" + username + ":" + port);
                }
                System.out.println("Connected to " + remoteUser + " (" + socket.getInetAddress().getHostAddress() + ":" + remotePort + ")");
            } else if (line.startsWith("GMSG:")) {
                // GMSG:<id>:<originPort>:<sender>:<message>
                String[] parts = line.split(":", 5);
                if (parts.length >= 5) {
                    String id = parts[1];
                    String originPortStr = parts[2];
                    String sender = parts[3];
                    String msg = parts[4];
                    if (seenMessages.add(id)) { // if newly seen
                        String timestamp = sdf.format(new Date());
                        String record = String.format("[%s] %s: %s", timestamp, sender, msg);
                        appendHistory(record);
                        System.out.println(record);
                        // forward to other peers except the one we got it from
                        forwardToPeers(line, self);
                    } // otherwise ignore (already seen)
                }
            } else if (line.startsWith("PM:")) {
                // PM:<sender>:<message>
                String[] parts = line.split(":", 3);
                if (parts.length >= 3) {
                    String sender = parts[1];
                    String msg = parts[2];
                    String timestamp = sdf.format(new Date());
                    String record = String.format("[%s] (private from %s) %s: %s", timestamp, sender, sender, msg);
                    appendHistory(record);
                    System.out.println(record);
                }
            } else {
                // raw/unknown - show it
                System.out.println("RAW from " + remoteUser + ": " + line);
            }
        }

        @Override
        public void run() {
            try {
                in  = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));

                // If outgoing connection, send HELLO first
                if (outgoing) {
                    send("HELLO:" + username + ":" + port);
                }

                String line;
                while ((line = in.readLine()) != null) {
                    handleIncomingLine(line, this);
                }
            } catch (IOException e) {
                // connection closed or error
            } finally {
                close();
            }
        }

        public void close() {
            try { if (!socket.isClosed()) socket.close(); } catch (IOException ignored) {}
        }
    }

    public static void main(String[] args) {
        String username = args.length > 0 ? args[0] : System.getProperty("user.name", "User");
        int port;
        if (args.length > 1) {
            port = Integer.parseInt(args[1]);
        } else {
            System.err.println("Please supply a port. Example: java Node Alice 5001 [peerHost:peerPort ...]");
            return;
        }

        List<String> initialPeers = new ArrayList<>();
        if (args.length > 2) {
            for (int i = 2; i < args.length; ++i) initialPeers.add(args[i]);
        }

        try {
            node2 node = new node2(username, port);
            node.startAccepting();

            // connect to initial peers if provided (these are NOT private by default)
            for (String p : initialPeers) {
                String[] hp = p.split(":", 2);
                if (hp.length == 2) {
                    node.connectTo(hp[0], Integer.parseInt(hp[1]));
                    // after connectTo above, we purposely set privatePeer to that connection.
                    // To avoid immediately going into private mode for initial peers, unset it:
                    node.privatePeer = null;
                }
            }

            BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
            System.out.println("[" + username + "] Type messages. Commands: /connect, /peers, /history, /general, /quit");
            String input;
            while ((input = console.readLine()) != null) {
                input = input.trim();
                if (input.isEmpty()) continue;

                if (input.startsWith("/")) {
                    // command processing
                    if (input.startsWith("/connect ")) {
                        String target = input.substring("/connect ".length()).trim();
                        String[] hp = target.split(":", 2);
                        if (hp.length == 2) {
                            node.connectTo(hp[0], Integer.parseInt(hp[1]));
                            System.out.println("Private mode ON. All typed messages will be sent privately to this peer. Use /general to return to global chat.");
                        } else {
                            System.out.println("Usage: /connect host:port");
                        }
                    } else if (input.equals("/peers")) {
                        node.listPeers();
                    } else if (input.equals("/history")) {
                        node.printHistory();
                    } else if (input.equals("/general")) {
                        node.privatePeer = null;
                        System.out.println("Switched to GENERAL mode. Messages will be gossiped to the network.");
                    } else if (input.equals("/quit")) {
                        node.shutdown();
                        break;
                    } else {
                        System.out.println("Unknown command.");
                    }
                } else {
                    // non-command input: either private mode or general
                    if (node.privatePeer != null) {
                        node.sendPrivate(input);
                    } else {
                        node.sendGeneral(input);
                    }
                }
            }
        } catch (BindException be) {
            System.err.println("Port " + port + " is already in use. Pick a different port.");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
