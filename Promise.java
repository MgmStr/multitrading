import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

public class Promise<T> {

    public enum State { PENDING, FULFILLED, REJECTED }

    public interface Executor<T> {
        void execute(Consumer<T> resolve, Consumer<Throwable> reject);
    }

    private State state = State.PENDING;
    private T result;
    private Throwable error;
    private final List<Runnable> pendingHandlers = new ArrayList<>();

    public Promise() {}

    public Promise(Executor<T> executor) {
        try {
            executor.execute(this::fulfill, this::reject);
        } catch (Throwable ex) {
            reject(ex);
        }
    }

    public static <T> Promise<T> resolved(T value) {
        Promise<T> p = new Promise<>();
        p.fulfill(value);
        return p;
    }

    public static <T> Promise<T> rejected(Throwable error) {
        Promise<T> p = new Promise<>();
        p.reject(error);
        return p;
    }

    public Promise<T> fulfill(T value) {
        List<Runnable> handlers;
        synchronized (this) {
            if (state != State.PENDING) return this;
            this.result = value;
            this.state  = State.FULFILLED;
            handlers = drainHandlers();
        }
        handlers.forEach(Runnable::run);
        return this;
    }

    public Promise<T> reject(Throwable error) {
        List<Runnable> handlers;
        synchronized (this) {
            if (state != State.PENDING) return this;
            this.error = error;
            this.state = State.REJECTED;
            handlers = drainHandlers();
        }
        handlers.forEach(Runnable::run);
        return this;
    }

    public <R> Promise<R> then(Function<T, R> onFulfilled) {
        return then(onFulfilled, null);
    }

    public <R> Promise<R> then(Function<T, R> onFulfilled,
                               Function<Throwable, R> onRejected) {
        Promise<R> next = new Promise<>();

        Runnable handler = () -> {
            if (state == State.FULFILLED) {
                if (onFulfilled == null) {
                    resolveNext(next, result);
                    return;
                }
                try {
                    resolveNext(next, onFulfilled.apply(result));
                } catch (Throwable ex) {
                    next.reject(ex);
                }
            } else {
                if (onRejected == null) {
                    next.reject(error);
                    return;
                }
                try {
                    resolveNext(next, onRejected.apply(error));
                } catch (Throwable ex) {
                    next.reject(ex);
                }
            }
        };

        boolean runNow;
        synchronized (this) {
            runNow = (state != State.PENDING);
            if (!runNow) pendingHandlers.add(handler);
        }
        if (runNow) handler.run();

        return next;
    }

    public Promise<T> _catch(Function<Throwable, T> onRejected) {
        return then(null, onRejected);
    }

    private static <R> void resolveNext(Promise<R> next, Object value) {
        if (value instanceof Promise) {
            ((Promise<R>) value).then(next::fulfill, next::reject);
        } else {
            next.fulfill((R) value);
        }
    }

    private List<Runnable> drainHandlers() {
        List<Runnable> copy = new ArrayList<>(pendingHandlers);
        pendingHandlers.clear();
        return copy;
    }
}