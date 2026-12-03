/*
 * Copyright 2024 Authors, Flipkart Internet Pvt. Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.appform.ranger.core.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.appform.ranger.core.healthcheck.HealthcheckStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class ServiceNode<T> {
    /** Longest supported warm-up duration (10 minutes), for both published and fallback values. */
    public static final long MAX_WARMUP_DURATION_MS = 600_000L;

    private String host;
    private int port;
    @Builder.Default
    private double routingWeight = 1.0;
    private T nodeData;
    @Builder.Default
    private HealthcheckStatus healthcheckStatus = HealthcheckStatus.healthy;
    @Builder.Default
    private long lastUpdatedTimeStamp = Long.MIN_VALUE;
    private long healthySinceTimeStamp;
    //Can be any scheme that you intend to init.
    @Builder.Default
    private String portScheme = PortSchemes.HTTP;
    /** Callee-declared healthy age at full warm-up weight; null lets the caller's fallback apply. */
    private Long warmupDurationMs;

    /**
     * Creates a node without a callee-declared warm-up duration, preserving the pre-existing constructor.
     *
     * @param host the node host
     * @param port the node port
     * @param routingWeight the node's relative routing weight
     * @param nodeData the node data
     * @param healthcheckStatus the node's health status
     * @param lastUpdatedTimeStamp the last update time in epoch milliseconds
     * @param healthySinceTimeStamp the time the node became healthy in epoch milliseconds
     * @param portScheme the port scheme
     */
    @SuppressWarnings("java:S107") // kept for source compatibility with existing callers
    public ServiceNode(final String host,
                       final int port,
                       final double routingWeight,
                       final T nodeData,
                       final HealthcheckStatus healthcheckStatus,
                       final long lastUpdatedTimeStamp,
                       final long healthySinceTimeStamp,
                       final String portScheme) {
        this(host, port, routingWeight, nodeData, healthcheckStatus, lastUpdatedTimeStamp,
             healthySinceTimeStamp, portScheme, null);
    }

    public ServiceNode(final String host,
                       final int port,
                       final T nodeData,
                       final HealthcheckStatus healthcheckStatus,
                       final long lastUpdatedTimeStamp,
                       final String portScheme) {
        this.host = host;
        this.port = port;
        this.routingWeight = 1.0;
        this.nodeData = nodeData;
        this.healthcheckStatus = healthcheckStatus;
        this.lastUpdatedTimeStamp = lastUpdatedTimeStamp;
        this.healthySinceTimeStamp = 0;
        this.portScheme = portScheme;
    }

    public String representation() {
        return String.format("%s:%d", host, port);
    }
}
