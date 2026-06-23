/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.vitess;

import static io.debezium.connector.vitess.TestHelper.TEST_SHARD_TO_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.vitess.pipeline.txmetadata.VitessOrderedTransactionMetadataFactory;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.heartbeat.Heartbeat.ScheduledHeartbeat;

class VitessConnectorConfigTest {

    @Test
    protected void shouldGetVitessHeartbeatImplWhenIntervalSet() {
        Configuration configuration = TestHelper.defaultConfig().with(
                Heartbeat.HEARTBEAT_INTERVAL, 1000).build();

        ScheduledHeartbeat heartbeat = new VitessHeartbeatFactory().getScheduledHeartbeat(
                new VitessConnectorConfig(configuration),
                null,
                null,
                null);

        assertThat(heartbeat).isNotNull();
        assertThat(heartbeat instanceof VitessHeartbeatImpl).isTrue();
    }

    @Test
    protected void shouldGetVitessHeartbeatNoOp() {
        Configuration configuration = TestHelper
                .defaultConfig()
                .build();

        ScheduledHeartbeat heartbeat = new VitessHeartbeatFactory().getScheduledHeartbeat(
                new VitessConnectorConfig(configuration),
                null,
                null,
                null);

        assertThat(heartbeat).isNotNull();
        assertThat(heartbeat).isEqualTo(ScheduledHeartbeat.NOOP_HEARTBEAT);
    }

    @Test
    protected void shouldExcludeEmptyShards() {
        Configuration configuration = TestHelper.defaultConfig().with(
                VitessConnectorConfig.EXCLUDE_EMPTY_SHARDS, true).build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.excludeEmptyShards()).isTrue();
    }

    @Test
    protected void shouldGetVitessTaskEpochShardMapConfig() {
        Configuration configuration = TestHelper.defaultConfig().with(
                VitessConnectorConfig.VITESS_TASK_SHARD_EPOCH_MAP_CONFIG, TEST_SHARD_TO_EPOCH.toString()).build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getVitessTaskShardEpochMap()).isEqualTo(TEST_SHARD_TO_EPOCH);
    }

    @Test
    protected void shouldGetVitessEpochShardMapConfig() {
        Configuration configuration = TestHelper.defaultConfig().with(
                VitessConnectorConfig.SHARD_EPOCH_MAP, TEST_SHARD_TO_EPOCH.toString()).build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getShardEpochMap()).isEqualTo(TEST_SHARD_TO_EPOCH.toString());
    }

    @Test
    protected void shouldGetVitessEpochShardMapConfigDefault() {
        Configuration configuration = TestHelper.defaultConfig().build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getShardEpochMap()).isEqualTo("");
    }

    @Test
    protected void shouldInvalidLoadBalancerPolicyFailValidation() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY, "foo").build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY), printConsumer);
        assertThat(inputs.size()).isEqualTo(1);
    }

    @Test
    protected void shouldRoundRobinLoadBalancerPolicyPassValidation() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY, "round_robin").build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY), printConsumer);
        assertThat(inputs.size()).isEqualTo(0);
    }

    @Test
    protected void shouldPickFirstLoadBalancerPolicyPassValidation() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY, "pick_first").build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY), printConsumer);
        assertThat(inputs.size()).isEqualTo(0);
    }

    @Test
    protected void shouldDefaultLoadBalancerPolicyPassValidation() {
        Configuration configuration = TestHelper.defaultConfig().build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.GRPC_DEFAULT_LOAD_BALANCING_POLICY), printConsumer);
        assertThat(inputs.size()).isEqualTo(0);
    }

    @Test
    protected void shouldImproperShardEpochMapFailValidation() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.SHARD_EPOCH_MAP, "foo").build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.SHARD_EPOCH_MAP), printConsumer);
        assertThat(inputs.size()).isEqualTo(1);
    }

    @Test
    protected void shouldEnableInheritEpoch() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.INHERIT_EPOCH, true).build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getInheritEpoch()).isTrue();
    }

    @Test
    protected void shouldValidateInheritEpochWithoutOrderedTransactionMetadata() {
        Configuration configuration = TestHelper.defaultConfig().with(VitessConnectorConfig.INHERIT_EPOCH, true).build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.INHERIT_EPOCH), printConsumer);
        assertThat(inputs.size()).isEqualTo(1);
    }

    @Test
    protected void shouldValidateInheritEpochWithOrderedTransactionMetadata() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(VitessConnectorConfig.INHERIT_EPOCH, true)
                .with(CommonConnectorConfig.TRANSACTION_METADATA_FACTORY, VitessOrderedTransactionMetadataFactory.class)
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> inputs = new ArrayList<>();
        Consumer<String> printConsumer = (input) -> {
            inputs.add(input);
        };
        connectorConfig.validateAndRecord(List.of(VitessConnectorConfig.INHERIT_EPOCH), printConsumer);
        assertThat(inputs.size()).isEqualTo(0);
    }

    @Test
    protected void shouldEnableStreamKeyspaceHeartbeatsConfig() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(VitessConnectorConfig.STREAM_KEYSPACE_HEARTBEATS, true)
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getStreamKeyspaceHeartbeats()).isTrue();
    }

    @Test
    protected void shouldEnableExcludeKeyspaceFromTableNameConfig() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(VitessConnectorConfig.EXCLUDE_KEYSPACE_FROM_TABLE_NAME, true)
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getExcludeKeyspaceFromTableName()).isTrue();
    }

    @Test
    protected void shouldExcludeKeyspaceFromTableNameConfigDefaultToFalse() {
        Configuration configuration = TestHelper.defaultConfig()
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getExcludeKeyspaceFromTableName()).isFalse();
    }

    @Test
    protected void shouldDefaultDisableStreamKeyspaceHeartbeatsConfig() {
        Configuration configuration = TestHelper.defaultConfig().build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        assertThat(connectorConfig.getStreamKeyspaceHeartbeats()).isFalse();
    }

    @Test
    protected void shouldFilterTablesToCopyWithSingleRegexPattern() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, TestHelper.TEST_UNSHARDED_KEYSPACE + ".numeric_.*")
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> allTables = Arrays.asList("numeric_table", "numeric_table2", "string_table", "enum_table");
        List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(connectorConfig, allTables);
        assertThat(tablesToCopy).containsExactlyInAnyOrder("numeric_table", "numeric_table2");
    }

    @Test
    protected void shouldFilterTablesToCopyWithMultipleRegexPatterns() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, TestHelper.TEST_UNSHARDED_KEYSPACE + ".numeric_.*," + TestHelper.TEST_UNSHARDED_KEYSPACE + ".string_.*")
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> allTables = Arrays.asList("numeric_table", "numeric_table2", "string_table", "string_table2", "enum_table");
        List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(connectorConfig, allTables);
        assertThat(tablesToCopy).containsExactlyInAnyOrder("numeric_table", "numeric_table2", "string_table", "string_table2");
    }

    @Test
    protected void shouldReturnEmptyListWhenSnapshotModeTablesNotSet() {
        Configuration configuration = TestHelper.defaultConfig().build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> allTables = Arrays.asList("numeric_table", "string_table");
        List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(connectorConfig, allTables);
        assertThat(tablesToCopy).isEmpty();
    }

    @Test
    protected void shouldReturnEmptyListWhenSnapshotModeTablesIsEmptyString() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, "")
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> allTables = Arrays.asList("numeric_table", "string_table", "enum_table");
        List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(connectorConfig, allTables);
        assertThat(tablesToCopy).isEmpty();
    }

    @Test
    protected void shouldFilterTablesToCopyWithExactTableName() {
        Configuration configuration = TestHelper.defaultConfig()
                .with(CommonConnectorConfig.SNAPSHOT_MODE_TABLES, TestHelper.TEST_UNSHARDED_KEYSPACE + ".numeric_table")
                .build();
        VitessConnectorConfig connectorConfig = new VitessConnectorConfig(configuration);
        List<String> allTables = Arrays.asList("numeric_table", "numeric_table2", "string_table");
        List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(connectorConfig, allTables);
        assertThat(tablesToCopy).containsExactly("numeric_table");
    }

}
