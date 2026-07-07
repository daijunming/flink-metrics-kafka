package org.apache.flink.metrics.dto;

import java.util.Map;

/**
 * MetricData 类用于表示度量数据的 DTO（指标数据传输对象）。
 * 它包含度量的名称、类型、值、时间戳和元数据。
 */
public class MetricData {
    private String jobName;
    private String appId;
    private String jobId;
    private String hostName;
    private String containerId;
    private String containerRule;
    private String metricName;
    private String metricType;
    private Object metricValue;
    private long metricTs;


    // 无参构造器用于 Jackson
    public MetricData() {
    }

    public MetricData(String metricName, String metricType, Object metricValue, long metricTs, Map<String, Object> metadata) {
        this.metricType = metricType;
        this.metricValue = metricValue;
        this.metricTs = metricTs;

        this.jobName = String.valueOf(metadata.get("job_name"));
        this.jobId = String.valueOf(metadata.get("job_id"));
        this.appId = String.valueOf(metadata.get("appId"));
        this.containerId = String.valueOf(metadata.get("containerId"));
        this.containerRule = String.valueOf(metadata.get("containerRule"));
        this.hostName = String.valueOf(metadata.get("hostname"));
        this.metricName=String.valueOf((metadata.get(metricName)));
    }

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName;
    }

    public String getJobId() {
        return jobId;
    }

    public void setJobId(String jobId) {
        this.jobId = jobId;
    }

    public String getHostName() {
        return hostName;
    }

    public void setHostName(String hostName) {
        this.hostName = hostName;
    }

    public String getContainerId() {
        return containerId;
    }

    public void setContainerId(String containerId) {
        this.containerId = containerId;
    }

    public String getContainerRule() {
        return containerRule;
    }

    public void setContainerRule(String containerRule) {
        this.containerRule = containerRule;
    }

    public String getMetricName() {
        return metricName;
    }

    public void setMetricName(String metricName) {
        this.metricName = metricName;
    }

    public String getMetricType() {
        return metricType;
    }

    public void setMetricType(String metricType) {
        this.metricType = metricType;
    }

    public Object getMetricValue() {
        return metricValue;
    }

    public void setMetricValue(Object metricValue) {
        this.metricValue = metricValue;
    }

    public long getMetricTs() {
        return metricTs;
    }

    public void setMetricTs(long metricTs) {
        this.metricTs = metricTs;
    }

    public String getAppId() {
        return appId;
    }

    public void setAppId(String appId) {
        this.appId = appId;
    }
}