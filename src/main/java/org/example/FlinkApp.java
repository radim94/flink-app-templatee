package org.example;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.contrib.streaming.state.RocksDBStateBackend;
//import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
//import org.apache.flink.state.api.OperatorIdentifier;
//import org.apache.flink.state.api.SavepointWriter;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.core.fs.FileSystem;

//import java.sql.Savepoint;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * Упрощенный пример Flink с RocksDB и S3.
 * Демонстрирует базовую интеграцию.
 */
public class FlinkApp {

    public static void main(String[] args) throws Exception {

        // ==================== НАСТРОЙКА ====================
        Configuration config = new Configuration();
        config.setString("fs.s3.endpoint", "http://localhost:8004");
        config.setString("s3.endpoint", "http://localhost:8004");
        config.setString("fs.s3a.endpoint", "http://localhost:8004");
        config.setString("s3a.endpoint", "http://localhost:8004");
        config.setString("state.backend", "rocksdb");
        config.setString("s3.endpoint.region", "");
        config.setString("s3a.endpoint.region", "");
        config.setString("fs.s3a.endpoint.region", "");
        config.setString("s3.region", "");
        config.setBoolean("s3.virtual.hosted.style.access", false);
        config.setBoolean("s3a.virtual.hosted.style.access", false);

        config.setBoolean("s3.dns.style", false);
        config.setBoolean("fs.s3a.dns.style", false);
        config.setBoolean("fs.s3a.bucket.create.enabled", false);

// Отключаем автоматическое определение endpoint
        config.setBoolean("fs.s3a.impl.disable.bucket", true);

        config.setString("log.level", "DEBUG");
        config.setString("s3.access.key", "minioadmin");
        config.setString("s3.secret.key", "minioadmin");

        config.setString("fs.s3a.access.key", "minioadmin");
        config.setString("fs.s3a.secret.key", "minioadmin");

        //config.setString("s3.path.style.access", "true");
        config.setBoolean("s3.path.style.access", true);
        config.setBoolean("s3a.path.style.access", true);
        config.setBoolean("fs.s3.path.style.access", true);
        config.setBoolean("fs.s3a.path.style.access", true);

        config.setString("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        config.setString("s3.fs.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        config.setString("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        config.setString("s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");

        config.setString("state.checkpoints.dir", "s3://example-bucket/flink-checkpoints/my-job");
        config.setString("state.savepoints.dir", "s3://example-bucket/flink-checkpoints/my-job");

        //config.setBoolean("fs.s3a.path.style.access", true);
        //config.setString("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");


        // Настройка RocksDB с S3 для чекпойнтов
        RocksDBStateBackend rocksDBBackend = new RocksDBStateBackend(
                "s3://example-bucket/flink-checkpoints/my-job",
                true  // инкрементальные чекпойнты
        );

        // Локальный путь для RocksDB данных (на дисках worker нод)
        rocksDBBackend.setDbStoragePath("/var/flink/rocksdb");

        FileSystem.initialize(config);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);

        env.setStateBackend(rocksDBBackend);

        // Включаем чекпойнты
        env.enableCheckpointing(10000); // каждые 10 секунд

        // === НАСТРОЙКА СОХРАНЕНИЯ ЧЕКПОИНТОВ ===
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();

        // 1. RETAIN_ON_CANCELLATION - сохранять при отмене
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
        );

        // Дополнительные настройки
        checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        checkpointConfig.setCheckpointTimeout(600000); // 10 минут
        checkpointConfig.setMinPauseBetweenCheckpoints(30000); // 30 секунд
        checkpointConfig.setMaxConcurrentCheckpoints(1);


        // Если хотим запустить с восстановлением из savepoint
        String existingSavepoint = "s3://flink-checkpoints/savepoints/savepoint-12345";
        //env.setDefaultSavepointDir("hdfs:///flink/savepoints");

        int maxParallelism = 128;

        //StateBootstrapTransformation<Account> transformation = OperatorTransformation
          //      .bootstrapWith(accountDataSet)
            //    .keyBy(acc -> acc.id)
              //  .transform(new AccountBootstrapper());


       // SavepointWriter
         //       .newSavepoint(env, new HashMapStateBackend(), maxParallelism)
           //     .withOperator(OperatorIdentifier.forUid("uid1"), null)
            //    .withOperator(OperatorIdentifier.forUid("uid2"), null)
             //   .write(existingSavepoint);



        // ==================== ДАННЫЕ ====================

        List<String> products = Arrays.asList(
                "laptop", "phone", "tablet", "watch", "headphones",
                "keyboard", "mouse", "monitor", "camera", "speaker"
        );

        // Создаем источник данных
        DataStream<String> productStream = env
                .addSource(new ProductSource(products))
                .name("Product Source");

        // ==================== ОБРАБОТКА ====================

        DataStream<Tuple2<String, Integer>> result = productStream
                .keyBy(product -> product)  // Группируем по продукту
                .map(new ProductCounter())  // Stateful обработка
                .name("Product Counter");

        // ==================== ВЫВОД ====================

        result.print();

        // ==================== ЗАПУСК ====================

        System.out.println("Starting Flink job with RocksDB and S3...");
        System.out.println("Checkpoints will be saved to: s3a://example-bucket/flink-checkpoints/my-job");
        System.out.println("RocksDB data stored locally at: /var/flink/rocksdb");

        env.execute("Simple Product Counter with RocksDB and S3");
    }

    // ==================== ИСТОЧНИК ДАННЫХ ====================

    static class ProductSource implements SourceFunction<String> {
        private final List<String> products;
        private volatile boolean running = true;
        private Random random = new Random();
        private int count = 0;

        ProductSource(List<String> products) {
            this.products = products;
        }

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            while (running && count < 100) {
                // Случайный продукт
                String product = products.get(random.nextInt(products.size()));

                // Собираем информацию о событии
                String event = String.format("%s|%d|%d",
                        product,
                        System.currentTimeMillis(),
                        random.nextInt(1000)  // цена
                );

                ctx.collect(event);
                count++;

                // Пауза между событиями
                Thread.sleep(500);

                // Логирование для демонстрации
                if (count % 20 == 0) {
                    System.out.println("Generated " + count + " events");
                }
            }

            // Сигнал завершения
            ctx.collect("END_OF_STREAM");
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    // ==================== STATEFUL ОБРАБОТКА ====================

    static class ProductCounter extends RichMapFunction<String, Tuple2<String, Integer>> {

        private ValueState<Integer> counterState;
        private ValueState<String> lastSeenState;

        @Override
        public void open(Configuration parameters) {
            System.out.println("Initializing state in task: " +
                    getRuntimeContext().getIndexOfThisSubtask());

            // Дескрипторы состояний
            ValueStateDescriptor<Integer> counterDesc =
                    new ValueStateDescriptor<>("productCounter", Integer.class);

            ValueStateDescriptor<String> lastSeenDesc =
                    new ValueStateDescriptor<>("lastSeenTime", String.class);

            // Получаем состояния (будут храниться в RocksDB)
            counterState = getRuntimeContext().getState(counterDesc);
            lastSeenState = getRuntimeContext().getState(lastSeenDesc);
        }

        @Override
        public Tuple2<String, Integer> map(String event) throws Exception {
            // Обработка сигнала завершения
            if ("END_OF_STREAM".equals(event)) {
                System.out.println("End of stream reached");
                return Tuple2.of("END", 0);
            }

            // Парсим событие: продукт|timestamp|price
            String[] parts = event.split("\\|");
            String product = parts[0];
            long timestamp = Long.parseLong(parts[1]);
            int price = Integer.parseInt(parts[2]);

            // Получаем текущее состояние из RocksDB
            Integer currentCount = counterState.value();
            if (currentCount == null) {
                currentCount = 0;
                System.out.println("First time seeing product: " + product);
            }

            // Обновляем состояние
            currentCount++;

            // Сохраняем в RocksDB
            counterState.update(currentCount);
            lastSeenState.update("Last seen: " + timestamp + ", Price: " + price);

            // Демонстрация чтения состояния для проверки
            Integer storedValue = counterState.value();
            System.out.println("Product: " + product +
                    ", Count: " + currentCount +
                    ", Stored in RocksDB: " + storedValue +
                    ", Will be checkpointed to S3");

            return Tuple2.of(product, currentCount);
        }

        @Override
        public void close() throws Exception {
            // Демонстрация финального состояния
            Integer finalCount = counterState.value();
            if (finalCount != null) {
                System.out.println("Final state value in task " +
                        getRuntimeContext().getIndexOfThisSubtask() + ": " + finalCount);
            }
        }
    }
}

