package org.apache.flink.cdc.connectors.kafka.source;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

public class KafkaLogDeserializationSchema implements KafkaRecordDeserializationSchema<Event> {


    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<Event> collector) throws IOException {

    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return null;
    }


}
