package rmslearning.sftp;

import com.tickloom.fs.FileIO;
import com.tickloom.fs.FileSystem;
import com.tickloom.fs.OpenMode;
import com.tickloom.future.TickCompletableFuture;

import java.nio.ByteBuffer;

/**
 * Atomic SFTP drop-directory operations built on Tickloom's {@link FileSystem}.
 *
 * <p>Uploads follow the production atomic publish pattern:
 * {@code write(.tmp) -> sync -> close -> rename(.tmp -> final) -> syncDirectory},
 * so pollers ignoring {@code *.tmp} never observe a half-written RPF file.
 */
public final class SftpFileChannel {

    private static final String TEMP_SUFFIX = ".tmp";

    private SftpFileChannel() {}

    public static boolean isTemporaryFile(String fileName) {
        return fileName.endsWith(TEMP_SUFFIX);
    }

    public static TickCompletableFuture<Void> uploadAtomic(FileSystem fs, String fileName, byte[] content) {
        String tmpName = fileName + TEMP_SUFFIX;
        return fs.open(tmpName, OpenMode.OPEN_OR_CREATE)
                .thenCompose(io -> writeAndClose(io, content))
                .thenCompose(ignored -> fs.rename(tmpName, fileName))
                .thenCompose(ignored -> fs.syncDirectory());
    }

    public static TickCompletableFuture<byte[]> download(FileSystem fs, String fileName) {
        return fs.open(fileName, OpenMode.OPEN_EXISTING)
                .thenCompose(SftpFileChannel::readAllAndClose);
    }

    private static TickCompletableFuture<Void> writeAndClose(FileIO io, byte[] content) {
        return io.write(ByteBuffer.wrap(content), 0)
                .thenCompose(ignored -> io.sync())
                .thenCompose(ignored -> io.close());
    }

    private static TickCompletableFuture<byte[]> readAllAndClose(FileIO io) {
        return io.size()
                .thenCompose(size -> io.read(0, size.intValue()))
                .thenCompose(buf -> {
                    byte[] bytes = new byte[buf.remaining()];
                    buf.get(bytes);
                    return io.close().thenApply(ignored -> bytes);
                });
    }
}
