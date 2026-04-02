package org.apache.flink.cdc.connectors.kafka.source;

import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.connector.kafka.source.KafkaSource;


public class KafkaDataSource implements DataSource {

    private final KafkaFactoryConfig kafkaFactoryConfig;
    public KafkaDataSource(KafkaFactoryConfig kafkaFactoryConfig) {
        this.kafkaFactoryConfig = kafkaFactoryConfig;
    }

    @Override
    public EventSourceProvider getEventSourceProvider() {

        KafkaSource<Event> kafkaSource = KafkaSource.<Event>builder()
                .setTopics(kafkaFactoryConfig.getTopic())
                //.setStartingOffsets(toOffsetsInitializer(bucketOffsets))
                .setDeserializer(new KafkaLogDeserializationSchema())
                .setGroupId(kafkaFactoryConfig.getGroupId())
                .setProperties(kafkaFactoryConfig.getProperties())
                .build();
        return FlinkSourceProvider.of(kafkaSource);
    }

    @Override
    public MetadataAccessor getMetadataAccessor() {
        return null;
    }
}
