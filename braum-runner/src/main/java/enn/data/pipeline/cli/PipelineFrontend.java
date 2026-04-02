package enn.data.pipeline.cli;

import org.apache.flink.cdc.composer.PipelineExecution;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/** The frontend entrypoint for the command-line interface of Flink CDC. */
public class PipelineFrontend {
    private static final Logger LOG = LoggerFactory.getLogger(PipelineFrontend.class);

    public static void main(String[] args) throws Exception {
        // Create executor and execute the pipeline
        PipelineExecution.ExecutionInfo result = new PipelineExecutor().run();
        // Print execution result
        printExecutionInfo(result);
    }

    private static void printExecutionInfo(PipelineExecution.ExecutionInfo info) {
        System.out.println("Pipeline has been submitted to cluster.");
        System.out.printf("Job ID: %s\n", info.getId());
        System.out.printf("Job Description: %s\n", info.getDescription());
    }
}
