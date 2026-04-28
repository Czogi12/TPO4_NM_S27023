/**
 *
 *  @author Nowakowski Maciej s27023
 *
 */

package zad1;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;

public class ChatClientTask extends FutureTask<Void> {
    private final ChatClient client;

    private ChatClientTask(ChatClient c, Callable<Void> task) {
        super(task);
        this.client = c;
    }

    public static ChatClientTask create(ChatClient c, List<String> msgs, int wait) {
        Callable<Void> task = () -> {
            c.login();
            if (wait != 0) Thread.sleep(wait);
            for (String msg : msgs) {
                c.send(msg);
                if (wait != 0) Thread.sleep(wait);
            }
            c.logout();
            if (wait != 0) Thread.sleep(wait);
            return null;
        };
        return new ChatClientTask(c, task);
    }

    public ChatClient getClient() {
        return client;
    }
}