/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.vitess;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Properties;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;
import io.debezium.spi.topic.TopicNamingStrategy;

class TableTopicNamingStrategyTest {

    @Test
    protected void shouldGetTopicNameWithoutShard() {
        TableId tableId = new TableId("shard", "keyspace", "table");
        final Properties props = new Properties();
        props.put("topic.delimiter", ".");
        props.put("topic.prefix", "prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.dataChangeTopic(tableId);
        assertThat(topicName).isEqualTo("prefix.table");
    }

    @Test
    protected void shouldGetOverrideDataChangeTopic() {
        TableId tableId = new TableId("shard", "keyspace", "table");
        final Properties props = new Properties();
        props.put("topic.delimiter", ".");
        props.put("topic.prefix", "prefix");
        props.put(TableTopicNamingStrategy.OVERRIDE_DATA_CHANGE_TOPIC_PREFIX.name(), "override-prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.dataChangeTopic(tableId);
        assertThat(topicName).isEqualTo("override-prefix.table");
    }

    @Test
    protected void shouldGetOverrideDataChangeTopicForHeartbeatTable() {
        TableId tableId = new TableId("shard", "keyspace", "heartbeat");
        final Properties props = new Properties();
        props.put("topic.delimiter", ".");
        props.put("topic.prefix", "prefix");
        props.put(TableTopicNamingStrategy.OVERRIDE_DATA_CHANGE_TOPIC_PREFIX_EXCLUDE_LIST.name(), "keyspace.heartbeat");
        props.put(TableTopicNamingStrategy.OVERRIDE_DATA_CHANGE_TOPIC_PREFIX.name(), "override-prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.dataChangeTopic(tableId);
        assertThat(topicName).isEqualTo("prefix.heartbeat");
    }

    @Test
    protected void shouldUseTopicPrefixIfOverrideIsNotSpecified() {
        TableId tableId = new TableId("shard", "keyspace", "table");
        final Properties props = new Properties();
        props.put("topic.delimiter", ".");
        props.put("topic.prefix", "prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.dataChangeTopic(tableId);
        assertThat(topicName).isEqualTo("prefix.table");
    }

    @Test
    protected void shouldGetOverrideSchemaChangeTopic() {
        final Properties props = new Properties();
        props.put("topic.prefix", "prefix");
        props.put(TableTopicNamingStrategy.OVERRIDE_SCHEMA_CHANGE_TOPIC.name(), "override-prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.schemaChangeTopic();
        assertThat(topicName).isEqualTo("override-prefix");
    }

    @Test
    protected void shouldUseTopicPrefixIfOverrideSchemaIsNotSpecified() {
        final Properties props = new Properties();
        props.put("topic.prefix", "prefix");
        TopicNamingStrategy strategy = new TableTopicNamingStrategy(props);
        String topicName = strategy.schemaChangeTopic();
        assertThat(topicName).isEqualTo("prefix");
    }

    @Test
    protected void shouldUseValidationsOfParentClass() {
        final Properties props = new Properties();
        props.put("topic.prefix", "invalid?.topic.name");
        assertThatThrownBy(() -> {
            new TableTopicNamingStrategy(props);
        }).isInstanceOf(ConnectException.class);
    }

    @Test
    protected void shouldThrowExceptionForInvalidOverrideDataChangeTopic() {
        final Properties props = new Properties();
        props.put("topic.prefix", "dev.database");
        props.put(TableTopicNamingStrategy.OVERRIDE_DATA_CHANGE_TOPIC_PREFIX.name(), "invalid?.topic.name");
        assertThatThrownBy(() -> {
            new TableTopicNamingStrategy(props);
        }).isInstanceOf(ConnectException.class);
    }

    @Test
    protected void shouldBlankOverrideTopicPrefixFailValidation() {
        final Properties props = new Properties();
        props.put("topic.prefix", "dev.database");
        props.put(TableTopicNamingStrategy.OVERRIDE_DATA_CHANGE_TOPIC_PREFIX.name(), "");
        assertThatThrownBy(() -> {
            new TableTopicNamingStrategy(props);
        }).isInstanceOf(ConnectException.class);
    }

    @Test
    protected void shouldThrowExceptionForInvalidOverrideSchemaChangeTopic() {
        final Properties props = new Properties();
        props.put("topic.prefix", "dev.database");
        props.put(TableTopicNamingStrategy.OVERRIDE_SCHEMA_CHANGE_TOPIC.name(), "invalid?.topic.name");
        assertThatThrownBy(() -> {
            new TableTopicNamingStrategy(props);
        }).isInstanceOf(ConnectException.class);
    }

    @Test
    protected void shouldBlankOverrideSchemaTopicPrefixFailValidation() {
        final Properties props = new Properties();
        props.put("topic.prefix", "dev.database");
        props.put(TableTopicNamingStrategy.OVERRIDE_SCHEMA_CHANGE_TOPIC.name(), "");
        assertThatThrownBy(() -> {
            new TableTopicNamingStrategy(props);
        }).isInstanceOf(ConnectException.class);
    }

}
