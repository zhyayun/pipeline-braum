package org.apache.flink.cdc.connectors.kafka.source;

import java.util.Properties;

public class KafkaFactoryConfig {

    private String topic;
    private String groupId;
    private Properties properties;

    public KafkaFactoryConfig(String topic,String groupId, Properties properties) {
        this.topic = topic;
        this.properties = properties;
        this.groupId = groupId;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Properties getProperties() {
        return properties;
    }

    public void setProperties(Properties properties) {
        this.properties = properties;
    }

    public String getGroupId() {
        return groupId;
    }

    public void setGroupId(String groupId) {
        this.groupId = groupId;
    }
}
