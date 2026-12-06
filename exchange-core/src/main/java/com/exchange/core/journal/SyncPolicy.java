package com.exchange.core.journal;

/**
 * When the journal calls fsync (FileChannel.force / MappedByteBuffer.force).
 *
 * <p>What survives what:
 * <pre>
 *                       process crash (kill -9)    OS crash / power loss
 *   NONE                yes (data is in the        no: dirty pages in the page cache
 *                       kernel page cache)          that were not yet written back are lost
 *   BATCH (group)       yes                        yes, up to the last committed batch
 *   EVERY_COMMAND       yes                        yes, every command
 * </pre>
 * BATCH gives EVERY_COMMAND's guarantee for everything that was acknowledged, because the engine only
 * publishes outputs after the commit: one fsync is shared by the whole batch (group commit, the same thing
 * InnoDB does with innodb_flush_log_at_trx_commit=1 and binlog group commit).
 */
public enum SyncPolicy {
    NONE, BATCH, EVERY_COMMAND
}
