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
import java.util.*;

public class ChatClient {
    private final String host;
    private final int port;
    private final String id;

    private SocketChannel channel;
    private Selector selector;
    private Thread readerThread;
    private volatile boolean running;

    private final List<String> chatLines = new ArrayList<>();
    private final StringBuilder readBuf = new StringBuilder();

    public ChatClient(String host, int port, String id) {
        this.host = host;
        this.port = port;
        this.id = id;
    }

    public void login() {
        try {
            selector = Selector.open();
            channel = SocketChannel.open();
            channel.configureBlocking(false);
            channel.connect(new InetSocketAddress(host, port));
            while (!channel.finishConnect()) Thread.sleep(1);
            channel.register(selector, SelectionKey.OP_READ);
            running = true;
            readerThread = new Thread(this::readLoop, "ChatClient-" + id);
            readerThread.start();
            sendRaw("LOGIN " + id + "\n");
        } catch (Exception e) {
            addError(e);
        }
    }

    public void send(String req) {
        try {
            sendRaw("MSG " + req + "\n");
        } catch (IOException e) {
            addError(e);
        }
    }

    public void logout() {
        try {
            sendRaw("LOGOUT\n");
        } catch (IOException e) {
            addError(e);
            running = false;
            if (selector != null) selector.wakeup();
        }

        if (readerThread != null) {
            try { readerThread.join(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        try { if (channel != null) channel.close(); } catch (IOException ignored) {}
        try { if (selector != null) selector.close(); } catch (IOException ignored) {}
    }

    public String getChatView() {
        StringBuilder sb = new StringBuilder();
        sb.append("=== ").append(id).append(" chat view\n");
        synchronized (chatLines) {
            for (String line : chatLines) sb.append(line).append('\n');
        }
        return sb.toString();
    }

    private void sendRaw(String s) throws IOException {
        if (channel == null) throw new IOException("Channel not connected");
        ByteBuffer buf = ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8));
        while (buf.hasRemaining()) {
            int n = channel.write(buf);
            if (n == 0) {
                try { Thread.sleep(1); } catch (InterruptedException ignored) {}
            }
        }
    }

    private void readLoop() {
        ByteBuffer buf = ByteBuffer.allocate(4096);
        try {
            while (running) {
                int ready = selector.select(100);
                if (!running) break;
                if (ready == 0) continue;
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isReadable()) continue;
                    buf.clear();
                    int r = channel.read(buf);
                    if (r < 0) {
                        running = false;
                        return;
                    }
                    if (r == 0) continue;
                    buf.flip();
                    readBuf.append(StandardCharsets.UTF_8.decode(buf));
                    int idx;
                    while ((idx = readBuf.indexOf("\n")) != -1) {
                        String line = readBuf.substring(0, idx);
                        readBuf.delete(0, idx + 1);
                        if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
                        synchronized (chatLines) { chatLines.add(line); }
                    }
                }
            }
        } catch (IOException e) {
            addError(e);
        } catch (ClosedSelectorException exception) {
        }
    }

    private void addError(Exception e) {
        synchronized (chatLines) {
            chatLines.add("*** " + e.toString());
        }
    }
}