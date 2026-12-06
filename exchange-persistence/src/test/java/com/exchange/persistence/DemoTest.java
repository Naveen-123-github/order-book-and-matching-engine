package com.exchange.persistence;

import com.exchange.persistence.demo.DbDeadlockDemo;
import com.exchange.persistence.demo.IsolationDemo;
import com.exchange.persistence.demo.IsolationDemo.WithdrawStrategy;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Each anomaly is first reproduced, then shown to be fixed. */
@Tag("mysql")
class DemoTest {
    static IsolationDemo isolation;
    static DbDeadlockDemo deadlock;

    @BeforeAll
    static void setUp() {
        Database db = TestDb.get();
        db.resetForTests();
        isolation = new IsolationDemo(db.dataSource());
        deadlock = new DbDeadlockDemo(db.dataSource());
    }

    @Test
    void readModifyWriteDoubleSpendsEvenUnderRepeatableRead() throws Exception {
        // MySQL REPEATABLE READ does not stop lost updates: the plain SELECT reads a snapshot, and the second
        // UPDATE simply waits for the first and then overwrites it. (PostgreSQL would abort it instead.)
        for (int iso : new int[]{Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ}) {
            IsolationDemo.Outcome o = isolation.concurrentWithdrawals(WithdrawStrategy.READ_MODIFY_WRITE, iso, 100, 70);
            assertEquals(2, o.successfulWithdrawals(), "both withdrawals succeed");
            assertEquals(30, o.finalBalance(), "...but only one was deducted: 140 paid out of 100");
            assertTrue(o.doubleSpent(100, 70));
        }
    }

    @Test
    void eachFixAllowsExactlyOneWithdrawal() throws Exception {
        for (WithdrawStrategy s : new WithdrawStrategy[]{WithdrawStrategy.SELECT_FOR_UPDATE,
                WithdrawStrategy.OPTIMISTIC_VERSION, WithdrawStrategy.CONDITIONAL_UPDATE}) {
            IsolationDemo.Outcome o = isolation.concurrentWithdrawals(s, Connection.TRANSACTION_READ_COMMITTED, 100, 70);
            assertEquals(1, o.successfulWithdrawals(), s.name());
            assertEquals(30, o.finalBalance(), s.name());
        }
    }

    @Test
    void nonRepeatableReadHappensInReadCommittedButNotRepeatableRead() throws Exception {
        assertArrayEquals(new long[]{100, 40},
                isolation.readTwiceWhileAnotherTransactionCommits(Connection.TRANSACTION_READ_COMMITTED));
        assertArrayEquals(new long[]{100, 100},
                isolation.readTwiceWhileAnotherTransactionCommits(Connection.TRANSACTION_REPEATABLE_READ));
    }

    @Test
    void naiveLockOrderDeadlocksAndGlobalOrderDoesNot() throws Exception {
        DbDeadlockDemo.Outcome naive = deadlock.run(false);
        assertEquals(1, naive.committed());
        assertEquals(1, naive.deadlockVictims(), "InnoDB must pick exactly one victim");
        String report = deadlock.latestDeadlockReport();
        System.out.println(report.lines().limit(25).reduce("", (a, b) -> a + b + "\n"));
        assertTrue(report.contains("LATEST DETECTED DEADLOCK"));

        DbDeadlockDemo.Outcome ordered = deadlock.run(true);
        assertEquals(2, ordered.committed());
        assertEquals(0, ordered.deadlockVictims());
    }
}
