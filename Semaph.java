import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class Semaph {
    AtomicInteger permits = new AtomicInteger(5);
    private final ConcurrentLinkedQueue<Thread> queue = new ConcurrentLinkedQueue<>();

    public void acquire(int n) {
        Thread self = Thread.currentThread();
        while(true){
            int p = permits.get();
            if (p >= n && permits.compareAndSet(p, p - n)) {
                return;
            }
            queue.offer(self);
            p = permits.get();
            if (p >= n && permits.compareAndSet(p, p - n)) {
                queue.remove(self);   // может быть no-op, если уже poll-нут
                return;
            }
            LockSupport.park(this);
            p = permits.get();
            if (p >= n && permits.compareAndSet(p, p - n)) {
                queue.remove(self);
                return;
            }
            queue.remove(self);
        }
    }
    void release(int n) {
        permits.addAndGet(n);
        int budget = n;
        Thread t;
        while (budget > 0 && (t = queue.poll()) != null) {
            LockSupport.unpark(t);
            budget--;
        }
    }
}

