package com.example;

import com.rabbitmq.client.AMQP;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.rabbitmq.RMQSink;
import org.apache.flink.streaming.connectors.rabbitmq.RMQSinkPublishOptions;
import org.apache.flink.streaming.connectors.rabbitmq.RMQSource;
import org.apache.flink.streaming.connectors.rabbitmq.common.RMQConnectionConfig;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class WordCountJob {

    // Dead-letter output tag
    public static final OutputTag<String> DLQ_TAG = new OutputTag<>("dead-letter-queue") {};

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // RabbitMQ connection
        RMQConnectionConfig rmqConfig = new RMQConnectionConfig.Builder()
                .setHost("rabbitmq")
                .setPort(5672)
                .setUserName("admin")
                .setPassword("admin")
                .setVirtualHost("/")
                .build();

        // RMQ Source
        RMQSource<String> source = new RMQSource<String>(
                rmqConfig,
                "input-queue",
                true,
                new SimpleStringSchema()
        );

        // Process messages with error handling
        SingleOutputStreamOperator<Tuple2<String, Integer>> parsed =
                env.addSource(source)
                        .process(new ProcessFunction<String, Tuple2<String, Integer>>() {
                            @Override
                            public void processElement(String value, Context ctx, Collector<Tuple2<String, Integer>> out) {
                                try {
                                    for (String word : value.toLowerCase().split("\\s+")) {
                                        if (!word.matches("[a-zA-Z]+")) {
                                            throw new RuntimeException("Invalid token: " + word);
                                        }
                                        out.collect(new Tuple2<>(word, 1));
                                    }
                                } catch (Exception e) {
                                    ctx.output(DLQ_TAG, "error=" + e.getMessage() + ",payload=" + value);
                                }
                            }
                        });

        // Windowed word count
        DataStream<String> wordCounts = parsed
                .keyBy(t -> t.f0)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .sum(1)
                .map(t -> t.f0 + "," + t.f1);

        // -----------------------------
        // RMQ Sink for output queue
        // -----------------------------
        RMQSink<String> outputSink = new RMQSink<>(
                rmqConfig,
                new SimpleStringSchema(),
                new RMQSinkPublishOptions<String>() {
                    @Override
                    public String computeRoutingKey(String message) { return "output-queue"; }

                    @Override
                    public String computeExchange(String message) { return ""; }

                    @Override
                    public AMQP.BasicProperties computeProperties(String message) {
                        return new AMQP.BasicProperties.Builder().build();
                    }
                }
        );
        wordCounts.addSink(outputSink);

        // -----------------------------
        // RMQ Sink for DLQ
        // -----------------------------
        RMQSink<String> dlqSink = new RMQSink<>(
                rmqConfig,
                new SimpleStringSchema(),
                new RMQSinkPublishOptions<String>() {
                    @Override
                    public String computeRoutingKey(String message) { return "dlq-queue"; }

                    @Override
                    public String computeExchange(String message) { return ""; }

                    @Override
                    public AMQP.BasicProperties computeProperties(String message) {
                        return new AMQP.BasicProperties.Builder().build();
                    }
                }
        );
        parsed.getSideOutput(DLQ_TAG).addSink(dlqSink);

        env.execute("Flink 1.20.3 WordCount with RabbitMQ DLQ");
    }
}
