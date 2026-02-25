package flowcontrol;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class Client {

    static String formatBytes(long bytes) {
        if (bytes < 0) return "n/a";
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f KB", bytes / 1024.0);
        return String.format("%.2f MB", bytes / (1024.0 * 1024));
    }

    public static void main(String[] args) throws Exception {
        int payloadBytes       = args.length > 0 ? Integer.parseInt(args[0]) : 1024 * 1024;
        int numClients         = args.length > 1 ? Integer.parseInt(args[1]) : 1;
        boolean respectFC      = args.length < 3 || !args[2].equals("nofc");

        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", 50052)
                .usePlaintext()
                .build();

        FlowControlGrpc.FlowControlStub stub = FlowControlGrpc.newStub(channel);

        UploadRequest request = UploadRequest.newBuilder()
                .setPayload(ByteString.copyFrom(new byte[payloadBytes]))
                .build();

        System.out.printf("Starting %d stream(s)  payload=%,d bytes  flow-control=%b%n",
                numClients, payloadBytes, respectFC);

        AtomicLong totalSent = new AtomicLong(0);
        List<ClientCallStreamObserver<UploadRequest>> observers = new ArrayList<>();

        for (int i = 0; i < numClients; i++) {
            final int id = i;

            StreamObserver<UploadRequest> requestObserver = stub.upload(new StreamObserver<>() {
                @Override public void onNext(UploadResponse r) {}
                @Override public void onError(Throwable t) {
                    System.err.printf("[stream-%d] error: %s%n", id, t.getMessage());
                }
                @Override public void onCompleted() {
                    System.out.printf("[stream-%d] done%n", id);
                }
            });

            ClientCallStreamObserver<UploadRequest> callObserver =
                    (ClientCallStreamObserver<UploadRequest>) requestObserver;
            observers.add(callObserver);

            Thread sender = new Thread(() -> {
                while (true) {
                    if (respectFC && !callObserver.isReady()) {
                        Thread.onSpinWait();
                    } else {
                        callObserver.onNext(request);
                        totalSent.incrementAndGet();
                    }
                }
            }, "sender-" + id);
            sender.setDaemon(true);
            sender.start();
        }

        BufferPoolMXBean directPool = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)
                .stream().filter(b -> b.getName().equals("direct")).findFirst().orElseThrow();

        long lastSent = 0;
        while (true) {
            Thread.sleep(1000);
            long now = totalSent.get();
            long readyCount = observers.stream().filter(ClientCallStreamObserver::isReady).count();
            System.out.printf("[client] sent=%d  rate=%d msg/s  ready=%d/%d  direct=%s%n",
                    now, now - lastSent, readyCount, numClients,
                    formatBytes(directPool.getMemoryUsed()));
            lastSent = now;
        }
    }
}
