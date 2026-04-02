package enn.data.pipeline.cli;

import enn.data.pipeline.cli.parser.PipelineDefinitionParser;
import enn.data.pipeline.cli.parser.YamlPipelineDefinitionParser;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.composer.PipelineExecution;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

/** Executor for doing the composing and submitting logic for {@link PipelineFrontend}. */
public class PipelineExecutor {

    private static final String PIPELINE_PAIMON_NAME = "pipeline-paimon.yaml";
    private static final String DATASET_PIPELINE_PAIMON_NAME = "dataset-pipeline-paimon.yaml";
    private static final String PIPELINE_FLUSS_NAME = "pipeline-fluss.yaml";
    private static final String ICEBERG_TASK_NAME = "dataset-pipeline-iceberg-hadoop.yaml";
    private static final String DATASET_ICEBERG_TASK_NAME = "dataset-pipeline-iceberg.yaml";
    private  static final Logger LOG = LoggerFactory.getLogger(PipelineExecutor.class);
    public PipelineExecution.ExecutionInfo run() throws Exception {

        PipelineDefinitionParser pipelineDefinitionParser = new YamlPipelineDefinitionParser();
        PipelineDef pipelineDef = pipelineDefinitionParser.parse(getContent(), new Configuration());
        org.apache.flink.configuration.Configuration configuration =
                new org.apache.flink.configuration.Configuration();
        StreamExecutionEnvironment environment;
        String osName = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        if (StringUtils.contains(osName, "mac")) {
            LOG.info("Using Mac OS X to start Flink, set RestOptions.PORT to 8999");
            configuration.set(RestOptions.PORT, 26290);
            environment = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
            environment.enableCheckpointing(60000);
            environment.setParallelism(2);
            environment.getCheckpointConfig().setCheckpointStorage("file:///Users/zhyayun/data/checkpoint");
        } else {
            environment = StreamExecutionEnvironment.getExecutionEnvironment();
        }
        // Create composer
        FlinkPipelineComposer composer = new FlinkPipelineComposer(environment);
        // Compose pipeline
        PipelineExecution execution = composer.compose(pipelineDef);
        // Execute or submit the pipeline
        return execution.execute();
    }

    private String getContent() throws Exception {
        InputStream inputStream =
                Thread.currentThread()
                        .getContextClassLoader()
                        .getResourceAsStream(DATASET_ICEBERG_TASK_NAME);
        assert inputStream != null;
        return IOUtils.toString(inputStream, StandardCharsets.UTF_8);
    }
}
