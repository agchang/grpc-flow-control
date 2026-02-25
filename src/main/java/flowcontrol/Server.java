package flowcontrol;

import io.grpc.ServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Server {

    public static void main(String[] args) throws Exception {
        int port = 50052;
        // Optional arg: artificial delay per message in ms, e.g. ./run.sh runServer --args="200"
        int sleepMs = args.length > 0 ? Integer.parseInt(args[0]) : 0;

        // Print Netty direct memory every second
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "memory-reporter");
            t.setDaemon(true);
            return t;
        });
        BufferPoolMXBean directPool = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)
                .stream().filter(b -> b.getName().equals("direct")).findFirst().orElseThrow();

        scheduler.scheduleAtFixedRate(() ->
                System.out.printf("[memory] direct: %s  (count=%d)%n",
                        formatBytes(directPool.getMemoryUsed()), directPool.getCount()),
                1, 1, TimeUnit.SECONDS);

        io.grpc.Server server = ServerBuilder.forPort(port)
                .executor(Executors.newFixedThreadPool(4))
                .addService(new FlowControlImpl(sleepMs))
                .build()
                .start();

        System.out.printf("Server listening on port %d  (sleep %d ms/msg)%n", port, sleepMs);
        server.awaitTermination();
    }

    static String formatBytes(long bytes) {
        if (bytes < 0) return "n/a";
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f KB", bytes / 1024.0);
        return String.format("%.2f MB", bytes / (1024.0 * 1024));
    }

    static class FlowControlImpl extends FlowControlGrpc.FlowControlImplBase {

        private final int sleepMs;

        FlowControlImpl(int sleepMs) { this.sleepMs = sleepMs; }

        @Override
        public StreamObserver<UploadRequest> upload(StreamObserver<UploadResponse> responseObserver) {
            ServerCallStreamObserver<UploadResponse> serverObserver =
                    (ServerCallStreamObserver<UploadResponse>) responseObserver;
            //serverObserver.disableAutoRequest();
            //serverObserver.request(Integer.MAX_VALUE);

            return new StreamObserver<>() {
                int count = 0;

                @Override
                public void onNext(UploadRequest request) {
                    count++;
                    System.out.printf("[server] msg #%d: %,d bytes%n",
                            count, request.getPayload().size());
                    if (sleepMs > 0) {
                        try { Thread.sleep(sleepMs); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    System.err.println("Stream error: " + t.getMessage());
                }

                @Override
                public void onCompleted() {
                    System.out.println("Stream completed. Total messages: " + count);
                    responseObserver.onNext(UploadResponse.newBuilder()
                            .setReceived(count).build());
                    responseObserver.onCompleted();
                }
            };
        }
    }
}
