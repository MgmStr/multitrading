import java.util.concurrent.*;

public class MyFuture<T> {//у меня его нет((
    public enum State { PENDING, DONE, FAILED, CANCELLED }

    private State state = State.PENDING;
    private T result;
    private Throwable error;

    public MyFuture() {}


    public static <T> MyFuture<T> supplyAsync(Callable<T> task) {
        MyFuture<T> f = new MyFuture<>();
        Thread t = new Thread(() -> {
            try { f.complete(task.call()); }
            catch (Throwable ex) { f.completeExceptionally(ex); }
        });
        t.setDaemon(true);
        t.start();
        return f;
    }

    public static <T> MyFuture<T> completed(T value) {
        MyFuture<T> f = new MyFuture<>();
        f.complete(value);
        return f;
    }

    public static <T> MyFuture<T> failed(Throwable error) {
        MyFuture<T> f = new MyFuture<>();
        f.completeExceptionally(error);
        return f;
    }

    public synchronized void complete(T value) {
        if (state != State.PENDING) return;
        this.result = value;
        this.state  = State.DONE;
        notifyAll();
    }

    public synchronized void completeExceptionally(Throwable error) {
        if (state != State.PENDING) return;
        this.error = error;
        this.state = State.FAILED;
        notifyAll();
    }

    public synchronized T get() throws InterruptedException, ExecutionException {
        while (state == State.PENDING) wait();
        return resolve();
    }

    public synchronized T get(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (state == State.PENDING) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new TimeoutException();
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
        return resolve();
    }

    public synchronized boolean isDone()      { return state != State.PENDING; }
    public synchronized boolean isCancelled() { return state == State.CANCELLED; }
    public synchronized boolean isFailed()    { return state == State.FAILED; }

    public synchronized boolean cancel() {
        if (state != State.PENDING) return false;
        state = State.CANCELLED;
        notifyAll();
        return true;
    }


    private T resolve() throws ExecutionException {
        switch (state) {
            case DONE:      return result;
            case FAILED:    throw new ExecutionException(error);
            case CANCELLED: throw new CancellationException();
            default:        throw new IllegalStateException("Unexpected state: " + state);
        }
    }
}
