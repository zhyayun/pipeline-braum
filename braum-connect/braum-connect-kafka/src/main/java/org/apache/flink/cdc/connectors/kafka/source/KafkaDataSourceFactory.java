package org.apache.flink.cdc.connectors.kafka.source;

import com.google.auto.service.AutoService;
import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.source.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Collections;
import java.util.Set;


@Internal
@AutoService(Factory.class)
public class KafkaDataSourceFactory implements DataSourceFactory {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaDataSourceFactory.class);

    public static final String IDENTIFIER = "kafka-source";
    private final KafkaFactoryConfig kafkaFactoryConfig;

    public KafkaDataSourceFactory(KafkaFactoryConfig kafkaFactoryConfig) {
        this.kafkaFactoryConfig = kafkaFactoryConfig;
    }

    @Override
    public DataSource createDataSource(Context context) {
        return new KafkaDataSource(kafkaFactoryConfig);
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Collections.emptySet();
    }

}
