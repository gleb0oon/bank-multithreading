import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Банковский счёт. Баланс хранится в копейках (long), чтобы не было ошибок округления. */
class Account {
    final int id;
    private long balance;
    final Lock lock = new ReentrantLock();

    Account(int id, long initialBalance) {
        if (initialBalance < 0) {
            throw new IllegalArgumentException("Начальный баланс не может быть отрицательным");
        }
        this.id = id;
        this.balance = initialBalance;
    }

    /** Вызывать только при захваченном lock. */
    long getBalanceUnsafe() {
        return balance;
    }

    void setBalanceUnsafe(long balance) {
        this.balance = balance;
    }

    long getBalance() {
        lock.lock();
        try {
            return balance;
        } finally {
            lock.unlock();
        }
    }
}

/** Запись журнала транзакций. */
record Transaction(long id, LocalTime time, String type, int from, int to,
                   long amount, boolean success, String message) {
    @Override
    public String toString() {
        return String.format("#%d [%s] %-8s from=%s to=%s amount=%d.%02d %s %s",
                id, time, type,
                from < 0 ? "-" : String.valueOf(from),
                to < 0 ? "-" : String.valueOf(to),
                amount / 100, amount % 100,
                success ? "OK" : "FAIL", message);
    }
}

/** Журнал транзакций (потокобезопасный). */
class TransactionLog {
    private final ConcurrentLinkedQueue<Transaction> entries = new ConcurrentLinkedQueue<>();
    private final AtomicLong counter = new AtomicLong();

    void add(String type, int from, int to, long amount, boolean success, String message) {
        entries.add(new Transaction(counter.incrementAndGet(), LocalTime.now(),
                type, from, to, amount, success, message));
    }

    List<Transaction> getAll() {
        return new ArrayList<>(entries);
    }

    void saveToFile(String fileName) throws IOException {
        try (PrintWriter out = new PrintWriter(fileName, "UTF-8")) {
            for (Transaction t : entries) {
                out.println(t);
            }
        }
    }
}

/** Банк: операции над счетами. */
class Bank {
    private final List<Account> accounts = new ArrayList<>();
    private final TransactionLog log = new TransactionLog();

    TransactionLog getLog() {
        return log;
    }

    /** Создание счёта с начальным балансом (до запуска потоков). */
    synchronized Account createAccount(long initialBalance) {
        Account acc = new Account(accounts.size(), initialBalance);
        accounts.add(acc);
        log.add("CREATE", -1, acc.id, initialBalance, true, "счёт создан");
        return acc;
    }

    int getAccountCount() {
        return accounts.size();
    }

    Account getAccount(int id) {
        return accounts.get(id);
    }

    boolean deposit(int id, long amount) {
        if (amount <= 0) {
            log.add("DEPOSIT", -1, id, amount, false, "некорректная сумма");
            return false;
        }
        Account acc = accounts.get(id);
        acc.lock.lock();
        try {
            acc.setBalanceUnsafe(acc.getBalanceUnsafe() + amount);
        } finally {
            acc.lock.unlock();
        }
        log.add("DEPOSIT", -1, id, amount, true, "");
        return true;
    }

    boolean withdraw(int id, long amount) {
        if (amount <= 0) {
            log.add("WITHDRAW", id, -1, amount, false, "некорректная сумма");
            return false;
        }
        Account acc = accounts.get(id);
        acc.lock.lock();
        try {
            if (acc.getBalanceUnsafe() < amount) {
                log.add("WITHDRAW", id, -1, amount, false, "недостаточно средств");
                return false;
            }
            acc.setBalanceUnsafe(acc.getBalanceUnsafe() - amount);
        } finally {
            acc.lock.unlock();
        }
        log.add("WITHDRAW", id, -1, amount, true, "");
        return true;
    }

    /**
     * Перевод между счетами.
     * Чтобы избежать взаимной блокировки (deadlock), блокировки всегда
     * захватываются в порядке возрастания id счетов.
     */
    boolean transfer(int fromId, int toId, long amount) {
        if (fromId == toId) {
            log.add("TRANSFER", fromId, toId, amount, false, "тот же счёт");
            return false;
        }
        if (amount <= 0) {
            log.add("TRANSFER", fromId, toId, amount, false, "некорректная сумма");
            return false;
        }
        Account from = accounts.get(fromId);
        Account to = accounts.get(toId);
        Account first = fromId < toId ? from : to;
        Account second = fromId < toId ? to : from;

        first.lock.lock();
        try {
            second.lock.lock();
            try {
                if (from.getBalanceUnsafe() < amount) {
                    log.add("TRANSFER", fromId, toId, amount, false, "недостаточно средств");
                    return false;
                }
                from.setBalanceUnsafe(from.getBalanceUnsafe() - amount);
                to.setBalanceUnsafe(to.getBalanceUnsafe() + amount);
            } finally {
                second.lock.unlock();
            }
        } finally {
            first.lock.unlock();
        }
        log.add("TRANSFER", fromId, toId, amount, true, "");
        return true;
    }

    /** Общая сумма на всех счетах (вызывать, когда потоки уже завершены). */
    long getTotal() {
        long sum = 0;
        for (Account a : accounts) {
            sum += a.getBalance();
        }
        return sum;
    }
}

public class Main {
    static final int ACCOUNTS = 10;
    static final long INITIAL_BALANCE = 100_000; // 1000.00
    static final int THREADS = 8;
    static final int TRANSFERS = 10_000;

    public static void main(String[] args) throws Exception {
        Bank bank = new Bank();
        for (int i = 0; i < ACCOUNTS; i++) {
            bank.createAccount(INITIAL_BALANCE);
        }

        long totalBefore = bank.getTotal();
        System.out.printf("Сумма до: %d.%02d%n", totalBefore / 100, totalBefore % 100);

        AtomicLong okCount = new AtomicLong();
        AtomicLong failCount = new AtomicLong();

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        long start = System.currentTimeMillis();

        for (int i = 0; i < TRANSFERS; i++) {
            pool.submit(() -> {
                Random rnd = new Random();
                int from = rnd.nextInt(ACCOUNTS);
                int to = rnd.nextInt(ACCOUNTS);
                long amount = 1 + rnd.nextInt(50_000); // до 500.00
                if (bank.transfer(from, to, amount)) {
                    okCount.incrementAndGet();
                } else {
                    failCount.incrementAndGet();
                }
            });
        }

        pool.shutdown();
        pool.awaitTermination(1, TimeUnit.MINUTES);
        long time = System.currentTimeMillis() - start;

        long totalAfter = bank.getTotal();
        boolean noNegative = true;
        System.out.println("\nБалансы счетов:");
        for (int i = 0; i < ACCOUNTS; i++) {
            long b = bank.getAccount(i).getBalance();
            if (b < 0) noNegative = false;
            System.out.printf("  Счёт %d: %d.%02d%n", i, b / 100, b % 100);
        }

        System.out.println("\n=== Итоговый отчёт ===");
        System.out.println("Потоков: " + THREADS);
        System.out.println("Попыток переводов: " + TRANSFERS);
        System.out.println("Успешных: " + okCount.get());
        System.out.println("Отклонённых: " + failCount.get());
        System.out.printf("Сумма после: %d.%02d%n", totalAfter / 100, totalAfter % 100);
        System.out.println("Общая сумма сохранена: " + (totalBefore == totalAfter ? "ДА" : "НЕТ"));
        System.out.println("Отрицательных балансов нет: " + (noNegative ? "ДА" : "НЕТ"));
        System.out.println("Время работы: " + time + " мс");

        bank.getLog().saveToFile("transactions.log");
        System.out.println("Записей в журнале: " + bank.getLog().getAll().size()
                + " (сохранён в transactions.log)");
    }
}
