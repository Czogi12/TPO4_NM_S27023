/**
 *
 *  @author Nowakowski Maciej s27023
 *
 */

package zad1;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class ChatServer {
    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private final String host;
    private final int port;

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread serverThread;
    private volatile boolean running;

    private final List<String> log = new ArrayList<>();
    private final Map<SocketChannel, ClientHandle> clients = new HashMap<>();

    private static class ClientHandle {
        final SocketChannel channel;
        String id;
        boolean loggedIn;
        final StringBuilder readBuf = new StringBuilder();
        ClientHandle(SocketChannel ch) { this.channel = ch; }
    }

    public ChatServer(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void startServer() {
        try {
            selector = Selector.open();
            serverChannel = ServerSocketChannel.open();
            serverChannel.configureBlocking(false);
            serverChannel.bind(new InetSocketAddress(host, port));
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);
            running = true;
            serverThread = new Thread(this::run, "ChatServer");
            serverThread.start();
            System.out.println("Server started");
        } catch (IOException e) {
            System.err.println("*** " + e);
        }
    }

    public void stopServer() {
        running = false;
        if (selector != null) selector.wakeup();
        if (serverThread != null) {
            try { serverThread.join(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        for (SocketChannel ch : new ArrayList<>(clients.keySet())) {
            try { ch.close(); } catch (IOException ignored) {}
        }
        clients.clear();
        try { if (serverChannel != null) serverChannel.close(); }
        catch (IOException ignored) {}
        try { if (selector != null) selector.close(); }
        catch (IOException ignored) {}
        System.out.println("\nServer stopped");
    }

    public String getServerLog() {
        StringBuilder sb = new StringBuilder();
        synchronized (log) {
            for (String e : log) sb.append(e).append('\n');
        }
        return sb.toString();
    }

    private void run() {
        ByteBuffer buf = ByteBuffer.allocate(8192);
        while (running) {
            try {
                int ready = selector.select(100);
                if (!running) break;
                if (ready == 0) continue;
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) continue;
                    try {
                        if (key.isAcceptable()) handleAccept();
                        else if (key.isReadable()) handleRead(key, buf);
                    } catch (IOException e) {
                        ClientHandle h = (ClientHandle) key.attachment();
                        if (h != null && h.loggedIn) {
                            broadcastAndLog(h.id + " logged out");
                            h.loggedIn = false;
                        }
                        closeKey(key);
                    }
                }
            } catch (IOException e) {
                if (running) System.err.println("*** " + e);
            }
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel ch = serverChannel.accept();
        if (ch == null) return;
        ch.configureBlocking(false);
        ClientHandle h = new ClientHandle(ch);
        ch.register(selector, SelectionKey.OP_READ, h);
        clients.put(ch, h);
    }

    private void handleRead(SelectionKey key, ByteBuffer buf) throws IOException {
        ClientHandle h = (ClientHandle) key.attachment();
        SocketChannel ch = (SocketChannel) key.channel();
        buf.clear();
        int n = ch.read(buf);
        if (n < 0) {
            if (h.loggedIn) {
                broadcastAndLog(h.id + " logged out");
                h.loggedIn = false;
            }
            closeKey(key);
            return;
        }
        if (n == 0) return;
        buf.flip();
        h.readBuf.append(StandardCharsets.UTF_8.decode(buf));
        int idx;
        while ((idx = h.readBuf.indexOf("\n")) != -1) {
            String line = h.readBuf.substring(0, idx);
            h.readBuf.delete(0, idx + 1);
            if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
            handleCommand(h, line);
        }
    }

    private void handleCommand(ClientHandle h, String line) {
        if (line.startsWith("LOGIN ")) {
            h.id = line.substring(6);
            h.loggedIn = true;
            broadcastAndLog(h.id + " logged in");
        } else if (line.startsWith("MSG ")) {
            broadcastAndLog(h.id + ": " + line.substring(4));
        } else if (line.equals("LOGOUT")) {
            broadcastAndLog(h.id + " logged out");
            h.loggedIn = false;
            try { h.channel.close(); } catch (IOException ignored) {}
            clients.remove(h.channel);
        }
    }

    private void broadcastAndLog(String msg) {
        String ts = LocalTime.now().format(TIME_FMT);
        synchronized (log) { log.add(ts + " " + msg); }
        byte[] bytes = (msg + "\n").getBytes(StandardCharsets.UTF_8);
        for (ClientHandle h : clients.values()) {
            if (!h.loggedIn) continue;
            ByteBuffer wb = ByteBuffer.wrap(bytes);
            try {
                while (wb.hasRemaining()) {
                    int w = h.channel.write(wb);
                    if (w == 0) break;
                }
            } catch (IOException ignored) {}
        }
    }

    private void closeKey(SelectionKey key) {
        try {
            ClientHandle h = (ClientHandle) key.attachment();
            if (h != null) clients.remove(h.channel);
            key.cancel();
            key.channel().close();
        } catch (IOException ignored) {}
    }
}